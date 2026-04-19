#include <iostream>
#include <string>
#include <vector>
#include <thread>
#include <chrono>

#include "echo.pb.h"
#include "math.pb.h"
#include "spark_rpc/etcd_registry.h"
#include "spark_rpc/load_balancer.h"
#include "spark_rpc/rpc_client.h"

int main(int argc, char* argv[]) {
    // 客户端仅需要 etcd 的地址。真正的后端服务器由 etcd 自动发现。
    std::cout << "[Etcd Client] Discovering via Etcd config ...\n";
    auto registry = std::make_shared<sparkpush::rpc::EtcdRegistry>();
    sparkpush::rpc::RoundRobinLoadBalancer lb;
    sparkpush::rpc::CodecOptions client_opt;
    
    sparkpush::rpc::RpcClientCluster cluster(*registry, lb, client_opt);

    int loops = argc >= 2 ? std::stoi(argv[1]) : 10;
    std::string base_payload = argc >= 3 ? argv[2] : "dynamic-etcd-test";

    int pass = 0;
    int fail = 0;

    for (int i = 1; i <= loops; ++i) {
        sparkpush::rpc::bench::EchoRequest req;
        req.set_payload(base_payload + "-" + std::to_string(i));
        sparkpush::rpc::bench::EchoReply resp;
        std::string err;

        // 向名为 "EchoService" 的集群发起调用
        bool ok = cluster.CallTyped("EchoService", "Echo", req, resp,
                                    sparkpush::rpc::SerializationType::kProtobuf,
                                    sparkpush::rpc::CompressionType::kNone,
                                    sparkpush::rpc::EncryptionType::kNone,
                                    3000, &err);
        
        if (ok) {
            std::cout << "[PASS] " << i << "/" << loops << " : " << resp.payload() << "\n";
            pass++;
        } else {
            std::cerr << "[FAIL] " << i << "/" << loops << " : " << err << "\n";
            fail++;
        }
        
        sparkpush::rpc::test::AddRequest add_req;
        add_req.set_a(i * 10);
        add_req.set_b(i * 20);
        sparkpush::rpc::test::AddReply add_resp;
        ok = cluster.CallTyped("MathService", "Add", add_req, add_resp,
                               sparkpush::rpc::SerializationType::kProtobuf,
                               sparkpush::rpc::CompressionType::kNone,
                               sparkpush::rpc::EncryptionType::kNone,
                               3000, &err);
        if (ok) {
            std::cout << "       [Math] " << add_req.a() << " + " << add_req.b() << " = " << add_resp.result() << "\n";
        } else {
            std::cerr << "       [Math FAIL] " << err << "\n";
        }
        
        // 稍微休眠，便于观察其它控制台起停 server 之后带来的动态寻址效果
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }

    std::cout << "\n========== 结果汇总 ==========" << std::endl;
    std::cout << "PASS: " << pass << "\n";
    if (fail > 0) {
        std::cout << "FAIL: " << fail << "\n";
    }

    return fail > 0 ? 1 : 0;
}
