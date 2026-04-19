#include <iostream>
#include <string>

#include <muduo/net/EventLoop.h>
#include <muduo/net/InetAddress.h>

#include "echo.pb.h"
#include "math.pb.h"
#include "spark_rpc/etcd_registry.h"
#include "spark_rpc/rpc_server.h"
#include "spark_rpc/serialization.h"

int main(int argc, char* argv[]) {
    // 类似于原有的 bench_server，但使用 Etcd 作为去向注册中心
    if (argc < 2) {
        std::cout << "Usage: spark_rpc_bench_etcd_server <port> [io_threads=1] [worker_threads=4]\n";
        return 0;
    }

    uint16_t port = static_cast<uint16_t>(std::stoi(argv[1]));
    int io_threads = argc >= 3 ? std::stoi(argv[2]) : 1;
    int worker_threads = argc >= 4 ? std::stoi(argv[3]) : 4;

    std::cout << "[Etcd Server] Initializing EtcdRegistry from config file...\n";
    auto registry = std::make_shared<sparkpush::rpc::EtcdRegistry>();

    sparkpush::rpc::CodecOptions options;
    muduo::net::EventLoop loop;
    muduo::net::InetAddress addr(port);
    sparkpush::rpc::RpcServer server(&loop, addr, io_threads, worker_threads, options);
    
    // 开启 Etcd 注册
    server.EnableRegistry(registry.get());

    // 简单回显：将请求 payload 加上 Etcd 来源证明返回
    server.RegisterHandlerTyped<sparkpush::rpc::bench::EchoRequest, sparkpush::rpc::bench::EchoReply>(
        "EchoService", "Echo",
        [port](const sparkpush::rpc::bench::EchoRequest& req, sparkpush::rpc::bench::EchoReply& resp, std::string* /*error*/) {
            resp.set_payload("Hello from Etcd Server (Port: " + std::to_string(port) + ") -> " + req.payload());
            return true;
        });

    // 数学服务：用来测试多 Service 复用租约以及正确隔离路由
    server.RegisterHandlerTyped<sparkpush::rpc::test::AddRequest, sparkpush::rpc::test::AddReply>(
        "MathService", "Add",
        [](const sparkpush::rpc::test::AddRequest& req, sparkpush::rpc::test::AddReply& resp, std::string* /*error*/) {
            resp.set_result(req.a() + req.b());
            return true;
        });

    std::cout << "[Etcd Server] Starting on port " << port << " and registering to Etcd...\n";
    server.Start();
    loop.loop();
    return 0;
}
