#include <iostream>
#include <string>
#include <vector>

#include "echo.pb.h"
#include "math.pb.h"
#include "spark_rpc/rpc_client.h"

// 测试用例结构体
struct TestCase {
    std::string name;
    sparkpush::rpc::SerializationType serialization;
    sparkpush::rpc::CompressionType   compression;
    sparkpush::rpc::EncryptionType    encryption;
    std::string payload;
};

int main(int argc, char* argv[]) {
    if (argc < 3) {
        std::cout << "Usage: spark_rpc_bench_example_client <host> <port>\n";
        return 0;
    }

    const std::string host = argv[1];
    const uint16_t port = static_cast<uint16_t>(std::stoi(argv[2]));

    // --- 初始化客户端 ---
    sparkpush::rpc::CodecOptions opt;
    sparkpush::rpc::Endpoint ep{host, port};
    sparkpush::rpc::RpcClient client(ep, opt);
    client.Start();

    // --- 定义多种组合的测试用例 ---
    std::string short_payload = "hello";              // 5 字节，低于压缩阈值（1024B）
    std::string long_payload  = std::string(2048, 'X'); // 2048 字节，触发真正压缩

    std::vector<TestCase> cases = {
        // 短 payload：所有压缩方式都会因阈值而降级为 kNone
        {"[不压缩 | 不加密 | 短payload]", sparkpush::rpc::SerializationType::kProtobuf,
         sparkpush::rpc::CompressionType::kNone, sparkpush::rpc::EncryptionType::kNone, short_payload},

        {"[Zlib   | 不加密 | 短payload]", sparkpush::rpc::SerializationType::kProtobuf,
         sparkpush::rpc::CompressionType::kZlib, sparkpush::rpc::EncryptionType::kNone, short_payload},

        {"[Zstd   | 不加密 | 短payload]", sparkpush::rpc::SerializationType::kProtobuf,
         sparkpush::rpc::CompressionType::kZstd, sparkpush::rpc::EncryptionType::kNone, short_payload},

        // 长 payload：真正触发压缩
        {"[不压缩 | 不加密 | 长payload]", sparkpush::rpc::SerializationType::kProtobuf,
         sparkpush::rpc::CompressionType::kNone, sparkpush::rpc::EncryptionType::kNone, long_payload},

        {"[Zlib   | 不加密 | 长payload]", sparkpush::rpc::SerializationType::kProtobuf,
         sparkpush::rpc::CompressionType::kZlib, sparkpush::rpc::EncryptionType::kNone, long_payload},

        {"[Zstd   | 不加密 | 长payload]", sparkpush::rpc::SerializationType::kProtobuf,
         sparkpush::rpc::CompressionType::kZstd, sparkpush::rpc::EncryptionType::kNone, long_payload},
    };

    // --- 逐一执行测试用例 ---
    int pass = 0, fail = 0;
    std::cout << "\n========== CallTyped 多组合测试 ==========" << std::endl;

    for (const auto& tc : cases) {
        sparkpush::rpc::bench::EchoRequest req;
        req.set_payload(tc.payload);
        sparkpush::rpc::bench::EchoReply resp;
        std::string err;

        bool ok = client.CallTyped("EchoService", "Echo", req, resp,
                                   tc.serialization,
                                   tc.compression,
                                   tc.encryption,
                                   3000, &err);
        if (!ok) {
            std::cerr << "FAIL " << tc.name << " -> " << err << "\n";
            ++fail;
        } else {
            bool data_ok = (resp.payload() == tc.payload);
            std::cout << (data_ok ? "PASS" : "WARN") << " " << tc.name
                      << " -> payload_size=" << resp.payload().size()
                      << (data_ok ? "" : " [data mismatch!]") << "\n";
            data_ok ? ++pass : ++fail;
        }
    }

    std::cout << "\n========== CallTyped MathService 测试 ==========" << std::endl;
    sparkpush::rpc::test::AddRequest add_req;
    add_req.set_a(50);
    add_req.set_b(150);
    sparkpush::rpc::test::AddReply add_resp;
    std::string err;
    bool ok = client.CallTyped("MathService", "Add", add_req, add_resp,
                               sparkpush::rpc::SerializationType::kProtobuf,
                               sparkpush::rpc::CompressionType::kNone,
                               sparkpush::rpc::EncryptionType::kNone, 3000, &err);
    if (!ok) {
        std::cerr << "FAIL CallTyped MathService -> " << err << "\n";
        ++fail;
    } else {
        bool math_ok = (add_resp.result() == 200);
        std::cout << (math_ok ? "PASS" : "FAIL") << " MathService.Add(50, 150) -> " 
                  << add_resp.result() << "\n";
        math_ok ? ++pass : ++fail;
    }

    std::cout << "\n========== 结果汇总 ==========" << std::endl;
    std::cout << "PASS: " << pass << " / " << (pass + fail) << "\n";
    if (fail > 0) {
        std::cout << "FAIL: " << fail << "\n";
    }

    client.Stop();
    return fail > 0 ? 1 : 0;
}
