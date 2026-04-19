#include <iostream>
#include <string>
#include <vector>

#include "echo.pb.h"
#include "math.pb.h"
#include "spark_rpc/rpc_client.h"
#include "spark_rpc/rpc_channel.h"
#include "spark_rpc/rpc_controller.h"

// 测试用例结构体：描述一次 RPC 调用的所有参数组合
struct TestCase {
    std::string name;
    sparkpush::rpc::CompressionType compression;
    sparkpush::rpc::EncryptionType  encryption;
    std::string payload;
};

int main(int argc, char* argv[]) {
    if (argc < 3) {
        std::cout << "Usage: channel_example <host> <port>\n";
        return 0;
    }

    const std::string host = argv[1];
    const uint16_t port = static_cast<uint16_t>(std::stoi(argv[2]));

    // --- 初始化底层客户端 ---
    sparkpush::rpc::CodecOptions opt;
    sparkpush::rpc::Endpoint ep{host, port};
    sparkpush::rpc::RpcClient client(ep, opt);
    client.Start();

    sparkpush::rpc::RpcChannel channel(&client);
    sparkpush::rpc::bench::EchoService_Stub stub(&channel);
    sparkpush::rpc::test::MathService_Stub math_stub(&channel);

    // --- 定义多种压缩/加密组合的测试用例 ---
    // 注意：payload 长度分为两档：< 1024 字节（低于压缩阈值）和 > 1024 字节（触发真正压缩）
    std::string short_payload = "hello-stub";                   // 10 字节，低于阈值
    std::string long_payload  = std::string(2048, 'L');         // 2048 字节，触发真正压缩

    std::vector<TestCase> cases = {
        {"[不压缩 | 不加密 | 短payload]",  sparkpush::rpc::CompressionType::kNone,  sparkpush::rpc::EncryptionType::kNone, short_payload},
        {"[不压缩 | 不加密 | 长payload]",  sparkpush::rpc::CompressionType::kNone,  sparkpush::rpc::EncryptionType::kNone, long_payload},
        {"[Zlib   | 不加密 | 短payload]",  sparkpush::rpc::CompressionType::kZlib,  sparkpush::rpc::EncryptionType::kNone, short_payload},
        {"[Zlib   | 不加密 | 长payload]",  sparkpush::rpc::CompressionType::kZlib,  sparkpush::rpc::EncryptionType::kNone, long_payload},
        {"[Zstd   | 不加密 | 短payload]",  sparkpush::rpc::CompressionType::kZstd,  sparkpush::rpc::EncryptionType::kNone, short_payload},
        {"[Zstd   | 不加密 | 长payload]",  sparkpush::rpc::CompressionType::kZstd,  sparkpush::rpc::EncryptionType::kNone, long_payload},
    };

    // --- 逐一执行测试用例 ---
    int pass = 0, fail = 0;
    std::cout << "\n========== Stub 多组合测试 ==========" << std::endl;

    for (const auto& tc : cases) {
        sparkpush::rpc::bench::EchoRequest req;
        req.set_payload(tc.payload);
        sparkpush::rpc::bench::EchoReply resp;

        // 每次调用都用新的 Controller，避免状态污染
        sparkpush::rpc::RpcController cntl;
        cntl.SetCompression(tc.compression);
        cntl.SetEncryption(tc.encryption);
        cntl.SetTimeout(3000);

        stub.Echo(&cntl, &req, &resp, nullptr);

        if (cntl.Failed()) {
            std::cerr << "FAIL " << tc.name << " -> " << cntl.ErrorText() << "\n";
            ++fail;
        } else {
            // 验证回声数据是否与发送相同
            bool data_ok = (resp.payload() == tc.payload);
            std::cout << (data_ok ? "PASS" : "WARN") << " " << tc.name
                      << " -> payload_size=" << resp.payload().size()
                      << (data_ok ? "" : " [data mismatch!]") << "\n";
            data_ok ? ++pass : ++fail;
        }
    }

    std::cout << "\n========== MathService_Stub 测试 ==========" << std::endl;
    sparkpush::rpc::test::AddRequest add_req;
    add_req.set_a(100);
    add_req.set_b(200);
    sparkpush::rpc::test::AddReply add_resp;
    sparkpush::rpc::RpcController math_cntl;
    math_stub.Add(&math_cntl, &add_req, &add_resp, nullptr);
    if (math_cntl.Failed()) {
        std::cerr << "FAIL MathService.Add -> " << math_cntl.ErrorText() << "\n";
        ++fail;
    } else {
        bool math_ok = (add_resp.result() == 300);
        std::cout << (math_ok ? "PASS" : "FAIL") << " MathService.Add(100, 200) -> " 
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
