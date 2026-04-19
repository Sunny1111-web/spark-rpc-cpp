#include <iostream>
#include <string>

#include <muduo/net/EventLoop.h>
#include <muduo/net/InetAddress.h>

#include "echo.pb.h"
#include "math.pb.h"
#include "spark_rpc/rpc_server.h"
#include "spark_rpc/serialization.h"

uint16_t s_port = 0;
int main(int argc, char* argv[]) {
    // Echo 服务端基准：
    // - 注册 Echo / EchoMeta 两个处理器
    // - Echo 直接回显 payload
    // - EchoMeta 支持大小写转换并返回 size
    // - 通过 io_threads / worker_threads 控制网络与业务线程
    if (argc < 2) {
        std::cout << "Usage: spark_rpc_bench_server <port> [io_threads=1] [worker_threads=4]\n";
        return 0;
    }

    uint16_t port = static_cast<uint16_t>(std::stoi(argv[1]));
    s_port = port;  ///这里使用全局变量存储是为了演示负载均衡
    int io_threads = argc >= 3 ? std::stoi(argv[2]) : 1;
    int worker_threads = argc >= 4 ? std::stoi(argv[3]) : 4;

    sparkpush::rpc::CodecOptions options;
    muduo::net::EventLoop loop;
    muduo::net::InetAddress addr(port);
    sparkpush::rpc::RpcServer server(&loop, addr, io_threads, worker_threads, options);

    // 简单回显：将请求 payload 原样返回
    server.RegisterHandlerTyped<sparkpush::rpc::bench::EchoRequest, sparkpush::rpc::bench::EchoReply>(
        "EchoService", "Echo",
        [](const sparkpush::rpc::bench::EchoRequest& req, sparkpush::rpc::bench::EchoReply& resp, std::string* /*error*/) {
            // std::cout << "port: " << s_port << ", Received EchoRequest with payload size: " << req.payload().size() << "\n";
            resp.set_payload(req.payload());
            return true;
        });

    // 带元信息的回显：可选大写转换并附带 size
    server.RegisterHandlerTyped<sparkpush::rpc::bench::EchoMetaRequest, sparkpush::rpc::bench::EchoMetaReply>(
        "EchoService", "EchoMeta",
        [](const sparkpush::rpc::bench::EchoMetaRequest& req, sparkpush::rpc::bench::EchoMetaReply& resp, std::string* /*error*/) {
            std::string data = req.payload();
            if (req.uppercase()) {
                for (auto& ch : data) {
                    ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
                }
            }
            resp.set_payload(std::move(data));
            resp.set_size(static_cast<uint32_t>(resp.payload().size()));
            return true;
        });

    // 注册 MathService::Add
    server.RegisterHandlerTyped<sparkpush::rpc::test::AddRequest, sparkpush::rpc::test::AddReply>(
        "MathService", "Add",
        [](const sparkpush::rpc::test::AddRequest& req, sparkpush::rpc::test::AddReply& resp, std::string* /*error*/) {
            resp.set_result(req.a() + req.b());
            return true;
        });

    server.Start();
    loop.loop();
    return 0;
}

