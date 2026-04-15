#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "echo.pb.h"
#include "spark_rpc/rpc_client.h"

int main(int argc, char* argv[]) {
    // 多线程多连接同步压测
    // - 每个线程独立 RpcClient，线程内串行请求
    // - 通过 promise 同步起跑，降低线程调度误差
    // - 汇总成功/失败/QPS 与平均延迟
    if (argc < 4) {
        std::cout << "Usage: spark_rpc_bench_multi <host> <port> <threads> [count_per_thread=10000]\n";
        return 0;
    }

    const std::string host = argv[1];
    const uint16_t port = static_cast<uint16_t>(std::stoi(argv[2]));
    const size_t threads = static_cast<size_t>(std::stoul(argv[3]));
    const size_t count_per_thread = (argc >= 5) ? static_cast<size_t>(std::stoul(argv[4])) : 10000;
    const size_t payload_size = 256;

    std::string payload(payload_size, 'x');
    sparkpush::rpc::bench::EchoRequest echo_req;
    echo_req.set_payload(payload);
    std::string serialized_req;
    if (!echo_req.SerializeToString(&serialized_req)) {
        std::cerr << "Serialize EchoRequest failed\n";
        return 1;
    }

    // 手动构造 RpcRequest 并复用 payload，避免重复序列化
    sparkpush::rpc::RpcRequest request;
    request.service = "EchoService";
    request.method = "Echo";
    request.payload = serialized_req;
    request.serialization = sparkpush::rpc::SerializationType::kProtobuf;

    sparkpush::rpc::Endpoint endpoint{host, port};
    sparkpush::rpc::CodecOptions options;

    std::atomic<size_t> success{0};
    std::atomic<size_t> fail{0};

    std::promise<void> start_promise;
    auto start_future = start_promise.get_future().share();

    std::vector<std::thread> workers;
    workers.reserve(threads);

    auto t0 = std::chrono::steady_clock::now();
    for (size_t i = 0; i < threads; ++i) {
        workers.emplace_back([&, i]() {
            // 每个线程创建独立客户端连接
            sparkpush::rpc::RpcClient client(endpoint, options);
            client.Start();

            start_future.wait();

            for (size_t n = 0; n < count_per_thread; ++n) {
                sparkpush::rpc::bench::EchoRequest echo_req;
                echo_req.set_payload(payload);
                sparkpush::rpc::bench::EchoReply reply;
                std::string err;
                bool ok = client.CallTyped("EchoService", "Echo", echo_req, reply,
                                           sparkpush::rpc::SerializationType::kProtobuf,
                                           sparkpush::rpc::CompressionType::kNone,
                                           sparkpush::rpc::EncryptionType::kNone, 3000, &err);
                if (!ok) {
                    std::cerr << "Call failed: " << err << "\n";
                    fail.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }
                if (reply.payload().size() != payload_size) {
                    fail.fetch_add(1, std::memory_order_relaxed);
                    continue;
                }
                success.fetch_add(1, std::memory_order_relaxed);
            }

            client.Stop();
        });
    }

    start_promise.set_value();

    // 等待所有线程完成
    for (auto& th : workers) {
        th.join();
    }
    auto t1 = std::chrono::steady_clock::now();

    double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    double seconds = ms / 1000.0;
    size_t total = threads * count_per_thread;
    double qps = seconds > 0 ? static_cast<double>(success.load()) / seconds : 0.0;
    double avg_ms = success.load() > 0 ? ms / static_cast<double>(success.load()) : 0.0;

    std::cout << "Total: " << total << " success: " << success.load() << " fail: " << fail.load() << "\n";
    std::cout << "Elapsed: " << ms << " ms, QPS: " << qps << ", Avg latency: " << avg_ms << " ms\n";

    return 0;
}

