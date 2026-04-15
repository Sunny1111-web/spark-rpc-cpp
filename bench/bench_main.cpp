#include <chrono>
#include <iostream>
#include <string>
#include <thread>

#include <muduo/net/EventLoop.h>
#include <muduo/net/InetAddress.h>

#include "echo.pb.h"
#include "spark_rpc/rpc_client.h"
#include "spark_rpc/serialization.h"

int main(int argc, char* argv[]) {
    // 基础压测：单连接同步调用
    // - 每次循环重新构造 EchoRequest，模拟真实 RPC
    // - 统计成功/失败、耗时、QPS 与平均延迟
    if (argc < 3) {
        std::cout << "Usage: spark_rpc_bench <host> <port> [count=10000]\n";
        return 0;
    }

    const size_t count = (argc >= 4) ? static_cast<size_t>(std::stoul(argv[3])) : 10000;
    const size_t payload_size = 256;
    std::string payload(payload_size, 'x');

    sparkpush::rpc::CodecOptions options;
    sparkpush::rpc::Endpoint endpoint{argv[1], static_cast<uint16_t>(std::stoi(argv[2]))};

    // 单连接场景，客户端在整个压测期间保持连接
    sparkpush::rpc::RpcClient client(endpoint, options);
    client.Start();

    size_t success = 0;
    size_t fail = 0;
    // 记录开始时间
    auto t0 = std::chrono::steady_clock::now();

    for (size_t i = 0; i < count; ++i) {
        sparkpush::rpc::bench::EchoRequest echo_req;
        echo_req.set_payload(payload);
        sparkpush::rpc::bench::EchoReply reply;
        std::string error;
        bool ok = client.CallTyped("EchoService", "Echo", echo_req, reply,
                                   sparkpush::rpc::SerializationType::kProtobuf,
                                   sparkpush::rpc::CompressionType::kNone,
                                   sparkpush::rpc::EncryptionType::kNone, 3000, &error);
        if (!ok) {
            std::cerr << "Call failed: " << error << "\n";
            ++fail;
            continue;
        }
        if (reply.payload().size() != payload_size) {
            ++fail;
            continue;
        }
        ++success;
    }

    // 统计耗时与吞吐
    auto t1 = std::chrono::steady_clock::now();
    double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
    double seconds = ms / 1000.0;
    double qps = seconds > 0 ? static_cast<double>(success) / seconds : 0.0;
    double avg_ms = success > 0 ? ms / static_cast<double>(success) : 0.0;

    std::cout << "Total: " << count << " success: " << success << " fail: " << fail << "\n";
    std::cout << "Elapsed: " << ms << " ms, QPS: " << qps << ", Avg latency: " << avg_ms << " ms\n";

    // Demonstrate EchoMeta with uppercase toggle
    sparkpush::rpc::bench::EchoMetaRequest meta_req;
    meta_req.set_payload("hello meta");
    meta_req.set_uppercase(true);
    sparkpush::rpc::bench::EchoMetaReply meta_resp;
    std::string meta_err;
    // 演示带大小写转换的 EchoMeta 接口
    if (client.CallTyped("EchoService", "EchoMeta", meta_req, meta_resp,
                         sparkpush::rpc::SerializationType::kProtobuf,
                         sparkpush::rpc::CompressionType::kNone,
                         sparkpush::rpc::EncryptionType::kNone, 3000, &meta_err)) {
        std::cout << "[EchoMeta] payload=" << meta_resp.payload() << " size=" << meta_resp.size() << "\n";
    } else {
        std::cout << "[EchoMeta] call failed: " << meta_err << "\n";
    }

    client.Stop();
    return 0;
}

