#include <iostream>
#include <string>
#include "echo.pb.h"
#include "math.pb.h"
#include "spark_rpc/load_balancer.h"
#include "spark_rpc/registry.h"
#include "spark_rpc/rpc_client.h"
#
int main(int argc, char* argv[]) {
    // 示例：使用注册中心 + 轮询负载均衡调用 Echo，默认注册两个节点
    // - 支持传入多个 host/port 对，自动写入 LocalRegistry
    // - RoundRobinLoadBalancer 在每次调用时切换下一个节点
    if (argc < 5 || argc % 2 != 1) {
        std::cout << "Usage: bench_example_cluster <host1> <port1> <host2> <port2> [payload=\"lb-test\"]\n";
        std::cout << "支持传入更多偶数对 host/port，例如 host1 port1 host2 port2 host3 port3\n";
        return 0;
    }
#
    // 解析 host/port 列表
    // 将命令行的 host/port 注册到本地注册中心
    sparkpush::rpc::LocalRegistry registry;
    for (int i = 1; i + 1 < argc; i += 2) {
        const std::string host = argv[i];
        const uint16_t port = static_cast<uint16_t>(std::stoi(argv[i + 1]));
        registry.Register("EchoService", {host, port});
        registry.Register("MathService", {host, port});
    }
    const std::string payload = (argc % 2 == 0) ? argv[argc - 1] : "lb-test";
#
    sparkpush::rpc::RoundRobinLoadBalancer lb;
    sparkpush::rpc::CodecOptions opt;
    sparkpush::rpc::RpcClientCluster cluster(registry, lb, opt);
#
    sparkpush::rpc::bench::EchoRequest req;
    req.set_payload(payload);
    sparkpush::rpc::bench::EchoReply resp;
    std::string err;
#
    for (int i = 0; i < 5; ++i) {
        bool ok = cluster.CallTyped("EchoService", "Echo", req, resp,
                                    sparkpush::rpc::SerializationType::kProtobuf,
                                    sparkpush::rpc::CompressionType::kNone,
                                    sparkpush::rpc::EncryptionType::kNone,
                                    3000, &err);
        if (ok) {
            std::cout << "[LB] Echo payload=" << resp.payload() << "\n";
        } else {
            std::cerr << "[LB] Echo call failed: " << err << "\n";
        }

        sparkpush::rpc::test::AddRequest add_req;
        add_req.set_a(10 * i);
        add_req.set_b(20 * i);
        sparkpush::rpc::test::AddReply add_resp;
        ok = cluster.CallTyped("MathService", "Add", add_req, add_resp,
                               sparkpush::rpc::SerializationType::kProtobuf,
                               sparkpush::rpc::CompressionType::kNone,
                               sparkpush::rpc::EncryptionType::kNone,
                               3000, &err);
        if (ok) {
            std::cout << "[LB] Math Add=" << add_resp.result() << "\n";
        } else {
            std::cerr << "[LB] Math call failed: " << err << "\n";
        }
    }
    

    return 0;
}

