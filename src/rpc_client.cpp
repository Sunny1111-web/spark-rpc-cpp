#include "spark_rpc/rpc_client.h"

#include <chrono>
#include <future>
#include <utility>

#include <muduo/net/EventLoop.h>
#include <muduo/net/EventLoopThread.h>

#include "spark_rpc/serialization.h"

namespace sparkpush::rpc {

namespace {

// 构造心跳帧，仅包含帧头
std::string MakeHeartbeatFrame(uint64_t request_id) {
    FrameHeader header;
    header.message_type = MessageType::kHeartbeat;
    header.request_id = request_id;
    header.body_length = 0;
    header.checksum = 0;

    std::string header_buf;
    if (!EncodeHeader(header, header_buf)) {
        return {};
    }
    return header_buf;
}

}  // namespace

RpcClient::RpcClient(const Endpoint& endpoint, CodecOptions options)
    : options_(std::move(options)), endpoint_(endpoint)
    {
    }

RpcClient::~RpcClient() {
    // 确保退出前关闭连接与事件循环
    Stop();
}

// 启动事件循环并尝试连接
bool RpcClient::Start() {
    loop_ = loop_thread_.startLoop();
    muduo::net::InetAddress addr(endpoint_.host, endpoint_.port);
    client_ = std::make_unique<muduo::net::TcpClient>(loop_, addr, "spark_rpc_client");
    client_->setConnectionCallback([this](const muduo::net::TcpConnectionPtr& conn) { OnConnection(conn); });
    client_->setMessageCallback([this](const muduo::net::TcpConnectionPtr& conn, muduo::net::Buffer* buf, muduo::Timestamp ts) {
        OnMessage(conn, buf, ts);
    });
    client_->connect();
    ScheduleHeartbeat();
    return true;
}

// 停止事件循环并释放资源
void RpcClient::Stop() {
    if (loop_ != nullptr) {
        if (heartbeat_scheduled_) {
            loop_->cancel(heartbeat_timer_);
            heartbeat_scheduled_ = false;
        }
        std::promise<void> closed;
        auto done = closed.get_future();
        loop_->runInLoop([this, &closed]() {
            if (conn_) {
                conn_->forceClose();
                conn_.reset();
            }
            closed.set_value();
        });
        done.wait();

        if (client_ != nullptr) {
            std::promise<void> destroyed;
            auto destroyed_future = destroyed.get_future();
            auto shared_client = std::shared_ptr<muduo::net::TcpClient>(std::move(client_));
            loop_->runInLoop([shared_client, &destroyed]() mutable {
                shared_client.reset();
                destroyed.set_value();
            });
            destroyed_future.wait();
        }

        loop_->quit();
        loop_ = nullptr;
    }
}

// 发送同步 RPC 请求，等待响应或超时
bool RpcClient::Call(RpcRequest request, RpcResponse& response, int timeout_ms, std::string* error) {
    if (!WaitConnected(timeout_ms)) {
        if (error != nullptr) {
            *error = "connection not ready";
        }
        return false;
    }
    request.request_id = next_id_.fetch_add(1);

    std::string frame;
    if (!EncodeRequest(request, options_, frame, error)) {
        return false;
    }
    // 在发包前，先在映射表中占个位，后续 IO 线程根据 ID 来填回响应结果并唤醒线程（Fulfill）
    {
        std::lock_guard<std::mutex> lock(mutex_);
        pending_.emplace(request.request_id, PendingCall{});
    }

    conn_->send(frame);
    // 阻塞等待（Wait）：当前线程在这里挂起（休眠），直到 IO 线程唤醒它或超时时间到
    RpcCallResult result;
    if (!WaitFor(request.request_id, timeout_ms, result)) {
        if (error != nullptr) {
            *error = "rpc call timeout";
        }
        return false;
    }
    if (!result.ok) {
        if (error != nullptr) {
            *error = result.error;
        }
        return false;
    }
    response = std::move(result.response);
    return true;
}

// 基于 protobuf Message 的调用入口
bool RpcClient::CallMessage(const std::string& service, const std::string& method, const google::protobuf::Message& request_msg,
                            google::protobuf::Message& response_msg, SerializationType serialization, CompressionType compression,
                            EncryptionType encryption, int timeout_ms, std::string* error) {
    RpcRequest req;
    req.service = service;
    req.method = method;
    req.serialization = serialization;
    req.compression = compression;
    req.encryption = encryption;

    if (!SerializeMessage(request_msg, serialization, req.payload, error)) {
        return false;
    }

    RpcResponse resp;
    if (!Call(std::move(req), resp, timeout_ms, error)) {
        return false;
    }

    if (!DeserializeMessage(resp.payload, serialization, response_msg, error)) {
        return false;
    }
    return true;
}

// 连接状态回调
void RpcClient::OnConnection(const muduo::net::TcpConnectionPtr& conn) {
    if (conn->connected()) {
        conn_ = conn;
        conn_->setTcpNoDelay(true);
        {
            std::lock_guard<std::mutex> lock(conn_mutex_);
            connected_ = true;
        }
        conn_cv_.notify_all();
    } else {
        conn_.reset();
        {
            std::lock_guard<std::mutex> lock(conn_mutex_);
            connected_ = false;
        }
        conn_cv_.notify_all();
    }
}

// 消息回调：从 Buffer 中提取完整帧
void RpcClient::OnMessage(const muduo::net::TcpConnectionPtr& /*conn*/, muduo::net::Buffer* buf, muduo::Timestamp) {
    // 1. 循环处理：因为 TCP 缓冲区可能一次性堆积了多个完整的数据包（粘包）
    // 所以必须使用 while 循环直到缓冲区数据不足一个 Header 为止
    while (buf->readableBytes() >= FrameHeader::kEncodedSize) {
        const char* data = buf->peek();
        FrameHeader header;
        std::string header_str(data, FrameHeader::kEncodedSize);
        if (!DecodeHeader(header_str, header)) {
            buf->retrieveAll();
            return;
        }
        size_t total_len = FrameHeader::kEncodedSize + header.body_length;
        // 判断半包：如果当前可用数据不足一个完整的帧，说明数据还没收全
        // 此时必须停止处理，退出循环，等待下一次数据到达
        if (buf->readableBytes() < total_len) {
            break;
        }
        std::string frame(data, total_len);
        buf->retrieve(total_len);
        // 业务分发：将这一帧完整的数据交给后续的解码和分发逻辑处理
        HandleFrame(frame);
    }
}

// 处理解码后的帧，目前只关心响应
void RpcClient::HandleFrame(const std::string& frame) {
    DecodedFrame decoded;
    std::string err;
    // 深度解码：根据帧头信息进行解密（AES）、解压（Zlib/Zstd）
    // 并将二进制 Body 反序列化为 RpcResponse 对象
    if (!DecodeFrame(frame, options_, decoded, &err)) {
        return;
    }
    if (decoded.type != MessageType::kResponse) {
        return;
    }
    Fulfill(decoded.response.request_id, decoded.response);
}

// 将响应放入等待表并唤醒等待线程
void RpcClient::Fulfill(uint64_t request_id, const RpcResponse& response) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = pending_.find(request_id);
    if (it == pending_.end()) {
        return;
    }
    it->second.result.ok = response.status_code == 0;
    it->second.result.response = response;
    it->second.result.error = response.error_message;
    it->second.ready = true;
    cv_.notify_all();
}

// 等待特定请求完成或超时
bool RpcClient::WaitFor(uint64_t request_id, int timeout_ms, RpcCallResult& result) {
    std::unique_lock<std::mutex> lock(mutex_);
    auto it = pending_.find(request_id);
    if (it == pending_.end()) {
        return false;
    }
    bool ok = cv_.wait_for(lock, std::chrono::milliseconds(timeout_ms), [&]() { return it->second.ready; });
    if (!ok) {
        pending_.erase(it);
        return false;
    }
    result = std::move(it->second.result);
    pending_.erase(it);
    return true;
}

// 发送心跳帧，如果连接已建立
void RpcClient::SendHeartbeat() {
    std::unique_lock<std::mutex> lock(conn_mutex_);
    if (!connected_ || !conn_) {
        return;
    }
    auto frame = MakeHeartbeatFrame(next_id_.fetch_add(1));
    if (frame.empty()) {
        return;
    }
    auto conn = conn_;
    lock.unlock();
    conn->send(frame);
}

// 定时调度心跳
void RpcClient::ScheduleHeartbeat() {
    if (loop_ == nullptr || heartbeat_scheduled_) {
        return;
    }
    heartbeat_timer_ = loop_->runEvery(static_cast<double>(heartbeat_interval_sec_), [this]() { SendHeartbeat(); });
    heartbeat_scheduled_ = true;
}

// 等待连接建立
bool RpcClient::WaitConnected(int timeout_ms) {
    std::unique_lock<std::mutex> lock(conn_mutex_);
    if (connected_) {
        return true;
    }
    bool ok = conn_cv_.wait_for(lock, std::chrono::milliseconds(timeout_ms), [&]() { return connected_; });
    return ok && connected_;
}

RpcClientCluster::RpcClientCluster(const ServiceRegistry& registry, LoadBalancer& load_balancer, CodecOptions options)
    : registry_(registry), load_balancer_(load_balancer), options_(std::move(options)) {}

RpcClientCluster::~RpcClientCluster() {
    for (auto& kv : clients_) {
        if (kv.second) {
            kv.second->Stop();
        }
    }
}

// 获取或创建到指定节点的客户端
RpcClient* RpcClientCluster::GetOrCreateClient(const Endpoint& endpoint) {
    const std::string key = MakeKey(endpoint);
    auto it = clients_.find(key);
    if (it != clients_.end()) {
        return it->second.get();
    }
    auto client = std::make_unique<RpcClient>(endpoint, options_);
    client->Start();
    auto* ptr = client.get();
    clients_.emplace(key, std::move(client));
    return ptr;
}

// 将 Endpoint 转成唯一 key
std::string RpcClientCluster::MakeKey(const Endpoint& endpoint) {
    return endpoint.host + ":" + std::to_string(endpoint.port);
}

// 按 service 调用，内部完成负载均衡
bool RpcClientCluster::Call(const std::string& service, RpcRequest request, RpcResponse& response, int timeout_ms,
                            std::string* error) {
    auto endpoints = registry_.List(service);
    if (endpoints.empty()) {
        if (error != nullptr) {
            *error = "no endpoint available";
        }
        return false;
    }
    Endpoint chosen = load_balancer_.Select(service, endpoints);
    if (chosen.host.empty() || chosen.port == 0) {
        if (error != nullptr) {
            *error = "invalid endpoint selected";
        }
        return false;
    }
    RpcClient* client = GetOrCreateClient(chosen);
    request.service = service;
    return client->Call(std::move(request), response, timeout_ms, error);
}

// 基于 protobuf 的便捷调用
bool RpcClientCluster::CallMessage(const std::string& service, const std::string& method,
                                   const google::protobuf::Message& request_msg, google::protobuf::Message& response_msg,
                                   SerializationType serialization, CompressionType compression, EncryptionType encryption,
                                   int timeout_ms, std::string* error) {
    RpcRequest req;
    req.method = method;
    req.serialization = serialization;
    req.compression = compression;
    req.encryption = encryption;
    if (!SerializeMessage(request_msg, serialization, req.payload, error)) {
        return false;
    }

    RpcResponse resp;
    if (!Call(service, std::move(req), resp, timeout_ms, error)) {
        return false;
    }
    return DeserializeMessage(resp.payload, serialization, response_msg, error);
}

}  // namespace sparkpush::rpc

