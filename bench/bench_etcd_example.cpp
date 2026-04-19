#include <iostream>
#include <string>
#include <thread>
#include <chrono>

#include "echo.pb.h"
#include "math.pb.h"
#include "spark_rpc/etcd_registry.h"
#include "spark_rpc/load_balancer.h"
#include "spark_rpc/rpc_client.h"
#include "spark_rpc/rpc_server.h"

int main() {
    std::cout << "[Etcd-Test] Connecting to Etcd via config \n";
    auto registry = std::make_shared<sparkpush::rpc::EtcdRegistry>();

    // ==========================================
    // 1. 启动并注册服务端
    // ==========================================
    muduo::net::InetAddress server_addr(9050);
    sparkpush::rpc::CodecOptions server_opt;
    
    std::thread server_thread([server_addr, server_opt, registry]() {
        muduo::net::EventLoop loop;
        sparkpush::rpc::RpcServer server(&loop, server_addr, 1, 2, server_opt);
        
        // 把我们的 Etcd 注册中心给 Server 用
        server.EnableRegistry(registry.get());

        // 注册业务 Handler
        server.RegisterHandlerTyped<sparkpush::rpc::bench::EchoRequest, sparkpush::rpc::bench::EchoReply>(
            "EchoService", "Echo",
            [](const sparkpush::rpc::bench::EchoRequest& req, sparkpush::rpc::bench::EchoReply& resp, std::string* /*err*/) {
                resp.set_payload("Hello from Etcd Discovered Node! Echo: " + req.payload());
                return true;
            }
        );

        server.RegisterHandlerTyped<sparkpush::rpc::test::AddRequest, sparkpush::rpc::test::AddReply>(
            "MathService", "Add",
            [](const sparkpush::rpc::test::AddRequest& req, sparkpush::rpc::test::AddReply& resp, std::string* /*err*/) {
                resp.set_result(req.a() + req.b());
                return true;
            });

        server.Start();
        std::cout << "[Etcd-Test] Server started on port 9050 and registered to Etcd.\n";
        
        loop.loop();
    });

    // 等待服务完成注册并且 Etcd 生效
    std::this_thread::sleep_for(std::chrono::seconds(2));

    // ==========================================
    // 2. 启动客户端，并动态发现服务
    // ==========================================
    sparkpush::rpc::RoundRobinLoadBalancer lb;
    sparkpush::rpc::CodecOptions client_opt;
    
    // 客户端直接传入这个 etcdRegistry，它会自动长轮询拿到最新的节点
    sparkpush::rpc::RpcClientCluster cluster(*registry, lb, client_opt);

    sparkpush::rpc::bench::EchoRequest req;
    req.set_payload("test-etcd-routing");
    sparkpush::rpc::bench::EchoReply resp;
    std::string err;

    std::cout << "[Etcd-Test] Client making RPC call via Etcd Discovery...\n";
    
    // 发起 RPC (完全不再需要硬编码服务地址)
    bool ok = cluster.CallTyped("EchoService", "Echo", req, resp,
                                sparkpush::rpc::SerializationType::kProtobuf,
                                sparkpush::rpc::CompressionType::kNone,
                                sparkpush::rpc::EncryptionType::kNone,
                                3000, &err);

    if (ok) {
        std::cout << "[Etcd-Test] SUCCESS! Received: " << resp.payload() << "\n";
    } else {
        std::cerr << "[Etcd-Test] FAILED to call: " << err << "\n";
    }

    sparkpush::rpc::test::AddRequest add_req;
    add_req.set_a(80);
    add_req.set_b(20);
    sparkpush::rpc::test::AddReply add_resp;
    ok = cluster.CallTyped("MathService", "Add", add_req, add_resp,
                           sparkpush::rpc::SerializationType::kProtobuf,
                           sparkpush::rpc::CompressionType::kNone,
                           sparkpush::rpc::EncryptionType::kNone,
                           3000, &err);
    if (ok) {
        std::cout << "[Etcd-Test] Math Add SUCCESS! Received: " << add_resp.result() << "\n";
    } else {
        std::cerr << "[Etcd-Test] Math Add FAILED to call: " << err << "\n";
    }

    std::this_thread::sleep_for(std::chrono::seconds(1));
    server_thread.detach();
    system("sleep 100");
    return 0;
}
