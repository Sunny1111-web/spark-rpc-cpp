#include "spark_rpc/rpc_server.h"

#include <utility>

#include "spark_rpc/codec.h"

namespace sparkpush::rpc {

RpcServer::RpcServer(muduo::net::EventLoop* loop, const muduo::net::InetAddress& addr, int io_threads, int worker_threads,
                     CodecOptions options)
    : server_(loop, addr, "spark_rpc_server"), options_(std::move(options)), worker_pool_(worker_threads, "rpc-worker") {
    server_.setThreadNum(io_threads);
    // 连接回调：配置 TCP 参数
    server_.setConnectionCallback([this](const muduo::net::TcpConnectionPtr& conn) { OnConnection(conn); });
    // 消息回调：解析帧
    server_.setMessageCallback([this](const muduo::net::TcpConnectionPtr& conn, muduo::net::Buffer* buf, muduo::Timestamp ts) {
        OnMessage(conn, buf, ts);
    });
    
    my_endpoint_.host = addr.toIp();
    my_endpoint_.port = addr.port();
}

RpcServer::~RpcServer() {
    if (registry_) {
        // 收集所有的唯一 service 进行下线
        std::unordered_map<std::string, bool> services;
        for (const auto& kv : handlers_) {
            auto pos = kv.first.find('#');
            if (pos != std::string::npos) {
                services[kv.first.substr(0, pos)] = true;
            }
        }
        for (const auto& kv : services) {
            registry_->Unregister(kv.first, my_endpoint_);
        }
    }
}

void RpcServer::EnableRegistry(Registry* registry) {
    registry_ = registry;
}

void RpcServer::RegisterHandler(const std::string& service, const std::string& method, RpcHandler handler) {
    handlers_[MakeHandlerKey(service, method)] = std::move(handler);
}

void RpcServer::Start() {
    worker_pool_.Start();
    server_.start();
    
    // 如果启用了服务注册中心，则在启动后将所提供的所有 service 注册上去
    if (registry_) {
        std::unordered_map<std::string, bool> services;
        for (const auto& kv : handlers_) {
            auto pos = kv.first.find('#');
            if (pos != std::string::npos) {
                services[kv.first.substr(0, pos)] = true;
            }
        }
        for (const auto& kv : services) {
            registry_->Register(kv.first, my_endpoint_);
        }
    }
}

// 连接建立/关闭时的处理
void RpcServer::OnConnection(const muduo::net::TcpConnectionPtr& conn) {
    if (conn->connected()) {
        // 禁用 Nagle 算法（Nagle's Algorithm）
        conn->setTcpNoDelay(true);
    }
}

// 从 Buffer 中解包帧并解码
void RpcServer::OnMessage(const muduo::net::TcpConnectionPtr& conn, muduo::net::Buffer* buf, muduo::Timestamp) {
    while (buf->readableBytes() >= FrameHeader::kEncodedSize) {
        const char* data = buf->peek();
        FrameHeader header;
        std::string header_str(data, FrameHeader::kEncodedSize);
        if (!DecodeHeader(header_str, header)) {
            fprintf(stderr, "[rpc_server] decode header failed, closing connection\n");
            conn->shutdown();
            return;
        }
        const size_t total_len = FrameHeader::kEncodedSize + header.body_length;
        if (buf->readableBytes() < total_len) {
            break;
        }
        std::string frame(data, total_len);
        buf->retrieve(total_len);

        DecodedFrame decoded;
        std::string error;
        if (!DecodeFrame(frame, options_, decoded, &error)) {
            fprintf(stderr, "[rpc_server] decode frame failed: %s\n", error.c_str());
            // 方案B：不直接断连，回复结构化错误响应
            // 帧头已在上方成功解码，request_id 是可靠的，客户端可据此唤醒等待线程
            RpcResponse err_resp;
            err_resp.request_id = header.request_id;  // 使用真实 ID，客户端 Fulfill 能精准找到等待者
            err_resp.status_code = -1;
            err_resp.error_message = "server decode failed: " + error;
            std::string err_frame;
            if (EncodeResponse(err_resp, options_, err_frame, nullptr)) {
                conn->send(err_frame);
            }
            // 解码失败意味着协议异常或数据损坏，关闭连接防止进一步污染
            conn->shutdown();
            return;
        }
        HandleDecodedFrame(conn, std::move(decoded));
    }
}

// 根据帧类型分发：请求或心跳
void RpcServer::HandleDecodedFrame(const muduo::net::TcpConnectionPtr& conn, DecodedFrame&& decoded) {
    if (decoded.type == MessageType::kRequest) {
        HandleRequest(conn, std::move(decoded.request));
        return;
    }
    if (decoded.type == MessageType::kHeartbeat) {
        RpcResponse response;
        response.request_id = decoded.response.request_id;
        std::string frame;
        EncodeResponse(response, options_, frame, nullptr);
        conn->send(frame);
    }
}

// 将请求投递到工作线程，执行业务 handler
void RpcServer::HandleRequest(const muduo::net::TcpConnectionPtr& conn, RpcRequest request) {
    worker_pool_.Submit([this, conn, req = std::move(request)]() mutable {
        RpcResponse response;
        response.request_id = req.request_id;
        response.serialization = req.serialization;
        response.compression = req.compression;
        response.encryption = req.encryption;

        std::string error;
        auto it = handlers_.find(MakeHandlerKey(req.service, req.method));
        if (it == handlers_.end()) {
            response.status_code = -1;
            response.error_message = "handler not found";
        } else {
            bool ok = it->second(req, response, &error);
            if (!ok) {
                response.status_code = -2;
                response.error_message = error;
            }
        }

        std::string frame;
        if (!EncodeResponse(response, options_, frame, &error)) {
            return;
        }
        conn->getLoop()->runInLoop([conn, frame = std::move(frame)]() { conn->send(frame); });
    });
}

// 拼接 handler 查找 key
std::string RpcServer::MakeHandlerKey(const std::string& service, const std::string& method) const {
    return service + "#" + method;
}

}  // namespace sparkpush::rpc

