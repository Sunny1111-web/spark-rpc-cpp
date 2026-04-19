#pragma once

#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <type_traits>

#include <google/protobuf/message.h>
#include <muduo/net/Buffer.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/InetAddress.h>
#include <muduo/net/TcpServer.h>

#include "spark_rpc/thread_pool.h"
#include "spark_rpc/codec.h"
#include "spark_rpc/serialization.h"
#include "spark_rpc/registry.h"

namespace sparkpush::rpc {

using RpcHandler = std::function<bool(const RpcRequest& request, RpcResponse& response, std::string* error)>;

class RpcServer {
public:
    // 创建 RPC 服务端，指定 IO 线程、工作线程和编解码配置
    RpcServer(muduo::net::EventLoop* loop, const muduo::net::InetAddress& addr, int io_threads, int worker_threads,
              CodecOptions options);
    ~RpcServer();

    // 启用服务发现注册中心
    void EnableRegistry(Registry* registry);

    // 注册原始处理器，request/response 由调用方自行解析与填充
    void RegisterHandler(const std::string& service, const std::string& method, RpcHandler handler);

    template <typename ReqMsg, typename RespMsg>
    void RegisterHandlerTyped(const std::string& service, const std::string& method,
                              std::function<bool(const ReqMsg& req, RespMsg& resp, std::string* error)> handler) {
        static_assert(std::is_base_of<google::protobuf::Message, ReqMsg>::value, "ReqMsg must be protobuf Message");
        static_assert(std::is_base_of<google::protobuf::Message, RespMsg>::value, "RespMsg must be protobuf Message");
        RpcHandler wrapper = [handler = std::move(handler)](const RpcRequest& request, RpcResponse& response,
                                                            std::string* error) -> bool {
            ReqMsg req_msg;
            if (!DeserializeMessage(request.payload, request.serialization, req_msg, error)) {
                return false;
            }
            RespMsg resp_msg;
            if (!handler(req_msg, resp_msg, error)) {
                return false;
            }
            return SerializeMessage(resp_msg, request.serialization, response.payload, error);
        };
        RegisterHandler(service, method, std::move(wrapper));
    }

    // 启动服务端（启动工作线程、监听端口）
    void Start();

private:
    // 连接与消息回调
    void OnConnection(const muduo::net::TcpConnectionPtr& conn);
    void OnMessage(const muduo::net::TcpConnectionPtr& conn, muduo::net::Buffer* buf, muduo::Timestamp);

    // 处理已解码帧与具体请求
    void HandleDecodedFrame(const muduo::net::TcpConnectionPtr& conn, DecodedFrame&& decoded);
    void HandleRequest(const muduo::net::TcpConnectionPtr& conn, RpcRequest request);

    // 生成 handler map 的 key：service#method
    std::string MakeHandlerKey(const std::string& service, const std::string& method) const;

    muduo::net::TcpServer server_;                     // muduo TcpServer
    CodecOptions options_;                             // 编解码配置
    sparkpush::ThreadPool worker_pool_;                // 业务线程池
    std::unordered_map<std::string, RpcHandler> handlers_;  // 注册的处理器表 <Service#Method, handler>
    
    Registry* registry_{nullptr};                      // 服务注册中心（可选）
    Endpoint my_endpoint_;                             // 当前服务地址
};

}  // namespace sparkpush::rpc

