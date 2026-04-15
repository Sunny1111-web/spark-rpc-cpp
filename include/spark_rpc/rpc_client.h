#pragma once

#include <atomic>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <type_traits>

#include <muduo/net/Buffer.h>
#include <muduo/net/EventLoopThread.h>
#include <muduo/net/TcpClient.h>
#include <muduo/net/TimerId.h>
#include <google/protobuf/message.h>

#include "spark_rpc/codec.h"
#include "spark_rpc/load_balancer.h"
#include "spark_rpc/registry.h"

namespace sparkpush::rpc {

struct RpcCallResult {
    bool ok{false};         // 是否成功
    RpcResponse response;   // 返回的响应包
    std::string error;      // 失败原因
};

class RpcClient {
public:
    // 创建单连接客户端，指定目标 Endpoint 及编解码选项
    RpcClient(const Endpoint& endpoint, CodecOptions options);
    ~RpcClient();

    // 启动事件循环并建立连接
    bool Start();
    // 停止事件循环，关闭连接
    void Stop();

    // 发送原始 RpcRequest，等待同步响应
    bool Call(RpcRequest request, RpcResponse& response, int timeout_ms, std::string* error);

    // 发送 protobuf Message，内部完成序列化与反序列化
    bool CallMessage(const std::string& service, const std::string& method, const google::protobuf::Message& request_msg,
                     google::protobuf::Message& response_msg, SerializationType serialization, CompressionType compression,
                     EncryptionType encryption, int timeout_ms, std::string* error);

    template <typename ReqMsg, typename RespMsg>
    bool CallTyped(const std::string& service, const std::string& method, const ReqMsg& request_msg, RespMsg& response_msg,
                   SerializationType serialization, CompressionType compression, EncryptionType encryption, int timeout_ms,
                   std::string* error) {
        static_assert(std::is_base_of<google::protobuf::Message, ReqMsg>::value, "ReqMsg must be protobuf Message");
        static_assert(std::is_base_of<google::protobuf::Message, RespMsg>::value, "RespMsg must be protobuf Message");
        return CallMessage(service, method, request_msg, response_msg, serialization, compression, encryption, timeout_ms, error);
    }

private:
    // 等待连接建立或超时
    bool WaitConnected(int timeout_ms);

    // 连接/消息回调
    void OnConnection(const muduo::net::TcpConnectionPtr& conn);
    void OnMessage(const muduo::net::TcpConnectionPtr& conn, muduo::net::Buffer* buf, muduo::Timestamp);
    void HandleFrame(const std::string& frame);

    // 将收到的响应填充到等待队列
    void Fulfill(uint64_t request_id, const RpcResponse& response);
    // 等待指定请求完成
    bool WaitFor(uint64_t request_id, int timeout_ms, RpcCallResult& result);

    // 心跳相关
    void SendHeartbeat();
    void ScheduleHeartbeat();

    muduo::net::EventLoopThread loop_thread_;    // 事件循环线程
    muduo::net::EventLoop* loop_{nullptr};       // 所属事件循环
    std::unique_ptr<muduo::net::TcpClient> client_;  // muduo TcpClient
    muduo::net::TcpConnectionPtr conn_;          // 活跃连接
    muduo::net::TimerId heartbeat_timer_;        // 心跳定时器句柄

    CodecOptions options_;                       // 编解码配置
    Endpoint endpoint_;                          // 目标服务节点
    std::atomic<uint64_t> next_id_{1};           // 自增请求 ID
    int heartbeat_interval_sec_{15};             // 心跳间隔（秒）
    bool heartbeat_scheduled_{false};            // 心跳是否已调度

    struct PendingCall {
        RpcCallResult result;    // 调用结果
        bool ready{false};       // 是否已完成
    };

    std::mutex mutex_;                                // 保护 pending_ 的锁
    std::condition_variable cv_;                      // 等待响应的条件变量
    std::unordered_map<uint64_t, PendingCall> pending_;  // 未完成调用表

    std::mutex conn_mutex_;                           // 保护连接状态
    std::condition_variable conn_cv_;                 // 连接等待条件变量
    bool connected_{false};                           // 连接是否就绪
};

class RpcClientCluster {
public:
    // 基于注册中心与负载均衡器的多节点客户端
    RpcClientCluster(const ServiceRegistry& registry, LoadBalancer& load_balancer, CodecOptions options);
    ~RpcClientCluster();

    // 按 service 调用 RPC，内部进行节点选择
    bool Call(const std::string& service, RpcRequest request, RpcResponse& response, int timeout_ms, std::string* error);

    // 基于 protobuf Message 的便捷接口
    bool CallMessage(const std::string& service, const std::string& method, const google::protobuf::Message& request_msg,
                     google::protobuf::Message& response_msg, SerializationType serialization, CompressionType compression,
                     EncryptionType encryption, int timeout_ms, std::string* error);

    template <typename ReqMsg, typename RespMsg>
    bool CallTyped(const std::string& service, const std::string& method, const ReqMsg& request_msg, RespMsg& response_msg,
                   SerializationType serialization, CompressionType compression, EncryptionType encryption, int timeout_ms,
                   std::string* error) {
        static_assert(std::is_base_of<google::protobuf::Message, ReqMsg>::value, "ReqMsg must be protobuf Message");
        static_assert(std::is_base_of<google::protobuf::Message, RespMsg>::value, "RespMsg must be protobuf Message");
        return CallMessage(service, method, request_msg, response_msg, serialization, compression, encryption, timeout_ms, error);
    }

private:
    // 获取或创建到指定节点的 RpcClient
    RpcClient* GetOrCreateClient(const Endpoint& endpoint);
    // 将 Endpoint 转为 map key
    static std::string MakeKey(const Endpoint& endpoint);

    const ServiceRegistry& registry_;                           // 服务发现
    LoadBalancer& load_balancer_;                               // 负载均衡策略
    CodecOptions options_;                                      // 编解码配置
    std::unordered_map<std::string, std::unique_ptr<RpcClient>> clients_;  // 每个节点的 client 缓存
};

}  // namespace sparkpush::rpc

