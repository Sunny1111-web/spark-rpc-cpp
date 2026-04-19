#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "echo.pb.h"
#include "spark_rpc/etcd_registry.h"
#include "spark_rpc/load_balancer.h"
#include "spark_rpc/rpc_client.h"

int main(int argc, char* argv[]) {
    // 基于 Etcd 的多线程客户端 QPS 压测
    if (argc < 2) {
        std::cout << "Usage: spark_rpc_bench_etcd_multi <threads> [count_per_thread=10000]\n";
        return 0;
    }

    const size_t threads = static_cast<size_t>(std::stoul(argv[1]));
    const size_t count_per_thread = (argc >= 3) ? static_cast<size_t>(std::stoul(argv[2])) : 10000;
    const size_t payload_size = 256;

    std::cout << "[Etcd Bench] Discovering via Etcd config ...\n";
    auto registry = std::make_shared<sparkpush::rpc::EtcdRegistry>();

    std::string payload(payload_size, 'x');

    std::atomic<size_t> success{0};
    std::atomic<size_t> fail{0};

    std::promise<void> start_promise;
    auto start_future = start_promise.get_future().share();

    std::vector<std::thread> workers;
    workers.reserve(threads);

    auto t0 = std::chrono::steady_clock::now();
    for (size_t i = 0; i < threads; ++i) {
        workers.emplace_back([&, i]() {
            // 每个线程一个属于自己的 RpcClientCluster 实例，因为 Cluster 内部维护了独占的负载均衡策略状态
            // （也可以全局共用一个 Cluster，但由于底层长连接 Map 未加多线程强锁，故推荐每个压测线程独立发起其对服务网关的请求）
            sparkpush::rpc::RoundRobinLoadBalancer lb;
            sparkpush::rpc::CodecOptions options;
            sparkpush::rpc::RpcClientCluster cluster(*registry, lb, options);

            start_future.wait();

            for (size_t n = 0; n < count_per_thread; ++n) {
                sparkpush::rpc::bench::EchoRequest echo_req;
                echo_req.set_payload(payload);
                sparkpush::rpc::bench::EchoReply reply;
                std::string err;
                
                bool ok = cluster.CallTyped("EchoService", "Echo", echo_req, reply,
                                            sparkpush::rpc::SerializationType::kProtobuf,
                                            sparkpush::rpc::CompressionType::kNone,
                                            sparkpush::rpc::EncryptionType::kNone, 3000, &err);
                if (!ok) {
                    std::cerr << "Call failed: " << err << "\n";
                    fail.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }
                
                // 由于 bench_etcd_server 在返回时拼接了 "Hello from Etcd Server ..." 前缀
                // 所以返回的 payload size 一定大于请求时的 payload_size
                if (reply.payload().size() < payload_size) {
                    fail.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }
                success.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    start_promise.set_value();

    for (auto& th : workers) {
        th.join();
    }
    auto t1 = std::chrono::steady_clock::now();

    double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    double seconds = ms / 1000.0;
    size_t total = threads * count_per_thread;
    double qps = seconds > 0 ? static_cast<double>(success.load()) / seconds : 0.0;
    double avg_ms = success.load() > 0 ? ms / static_cast<double>(success.load()) : 0.0;

    std::cout << "\n========== Etcd Multi-Thread Benchmark ==========\n";
    std::cout << "Threads: " << threads << ", Count/Thread: " << count_per_thread << "\n";
    std::cout << "Total: " << total << " success: " << success.load() << " fail: " << fail.load() << "\n";
    std::cout << "Elapsed: " << ms << " ms, QPS: " << qps << ", Avg latency: " << avg_ms << " ms\n";

    return 0;
}
