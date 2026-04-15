#include <atomic>
#include <chrono>
#include <future>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include "echo.pb.h"
#include "spark_rpc/rpc_client.h"

// 异步/流水线式压测：
// - 多线程 + 每线程多连接的并发模型
// - 全局原子计数控制总请求数，避免各线程各自完成后总量超发
// - 每个工作单元复用一个 RpcClient，连通后持续发请求
int main(int argc, char* argv[]) {
    if (argc < 4) {
        std::cout << "Usage: spark_rpc_bench_async <host> <port> <threads> [count_per_thread=10000] [conns_per_thread=1]\n";
        return 0;
    }

    const std::string host = argv[1];
    const uint16_t port = static_cast<uint16_t>(std::stoi(argv[2]));
    const size_t threads = static_cast<size_t>(std::stoul(argv[3]));
    const size_t count_per_thread = (argc >= 5) ? static_cast<size_t>(std::stoul(argv[4])) : 10000;
    const size_t conns_per_thread = (argc >= 6) ? static_cast<size_t>(std::stoul(argv[5])) : 1;
    const size_t payload_size = 256;

    std::string payload(payload_size, 'x');
    sparkpush::rpc::bench::EchoRequest echo_req;
    echo_req.set_payload(payload);
    std::string serialized_req;
    if (!echo_req.SerializeToString(&serialized_req)) {
        std::cerr << "Serialize EchoRequest failed\n";
        return 1;
    }

    // 预先序列化，后续请求直接复用 payload，减少循环内开销
    sparkpush::rpc::RpcRequest request;
    request.service = "EchoService";
    request.method = "Echo";
    request.payload = serialized_req;
    request.serialization = sparkpush::rpc::SerializationType::kProtobuf;

    sparkpush::rpc::Endpoint endpoint{host, port};
    sparkpush::rpc::CodecOptions options;

    const size_t total_requests = threads * count_per_thread;
    std::atomic<size_t> dispatched{0};
    std::atomic<size_t> success{0};
    std::atomic<size_t> fail{0};

    // 用 promise 同步起跑，保证线程同时发起，减少冷启动偏差
    std::promise<void> start_promise;
    auto start_future = start_promise.get_future().share();

    std::vector<std::thread> workers;
    workers.reserve(threads * conns_per_thread);

    auto t0 = std::chrono::steady_clock::now();

    for (size_t t = 0; t < threads; ++t) {
        for (size_t c = 0; c < conns_per_thread; ++c) {
            workers.emplace_back([&, t, c]() {
                // 每个工作单元创建独立客户端，避免连接复用造成的串行瓶颈
                sparkpush::rpc::RpcClient client(endpoint, options);
                client.Start();

                start_future.wait();

                while (true) {
                    // 全局调度计数，保证总请求数固定
                    size_t idx = dispatched.fetch_add(1, std::memory_order_relaxed);
                    if (idx >= total_requests) {
                        break;
                    }
                    sparkpush::rpc::RpcResponse response;
                    std::string err;
                    bool ok = client.Call(request, response, 3000, &err);
                    if (!ok || response.status_code != 0) {
                        fail.fetch_add(1, std::memory_order_relaxed);
                        continue;
                    }
                    sparkpush::rpc::bench::EchoReply reply;
                    if (!reply.ParseFromString(response.payload) || reply.payload().size() != payload_size) {
                        fail.fetch_add(1, std::memory_order_relaxed);
                        continue;
                    }
                    success.fetch_add(1, std::memory_order_relaxed);
                }

                client.Stop();
            });
        }
    }

    start_promise.set_value();

    for (auto& th : workers) {
        th.join();
    }

    auto t1 = std::chrono::steady_clock::now();
    double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    double seconds = ms / 1000.0;
    double qps = seconds > 0 ? static_cast<double>(success.load()) / seconds : 0.0;
    double avg_ms = success.load() > 0 ? ms / static_cast<double>(success.load()) : 0.0;

    std::cout << "Total: " << total_requests << " success: " << success.load() << " fail: " << fail.load() << "\n";
    std::cout << "Elapsed: " << ms << " ms, QPS: " << qps << ", Avg latency: " << avg_ms << " ms\n";

    return 0;
}

