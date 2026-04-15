#include <iostream>
#include <string>
#
#include "echo.pb.h"
#include "spark_rpc/rpc_client.h"
#
int main(int argc, char* argv[]) {
    // 示例：单节点调用 Echo，便于快速验证客户端链路与编解码配置
    if (argc < 3) {
        std::cout << "Usage: bench_example_client <host> <port> [payload=\"hello\"]\n";
        return 0;
    }
#
    const std::string host = argv[1];
    const uint16_t port = static_cast<uint16_t>(std::stoi(argv[2]));
    std::string payload = (argc >= 4) ? argv[3] : "hello";
#
    // 默认不压缩、不加密，保持链路简单
    sparkpush::rpc::CodecOptions opt;
    sparkpush::rpc::Endpoint ep{host, port};
    sparkpush::rpc::RpcClient client(ep, opt);
    client.Start();
#
    // 构造请求与响应对象，CallTyped 会自动填充 resp
    sparkpush::rpc::bench::EchoRequest req;
    req.set_payload(payload);
    sparkpush::rpc::bench::EchoReply resp;
    std::string err;
#
    bool ok = client.CallTyped("EchoService", "Echo", req, resp,
                               sparkpush::rpc::SerializationType::kProtobuf,
                               sparkpush::rpc::CompressionType::kNone,
                               sparkpush::rpc::EncryptionType::kNone,
                               3000, &err);
    if (ok) {
        std::cout << "[Echo] payload=" << resp.payload() << "\n";
    } else {
        std::cerr << "[Echo] call failed: " << err << "\n";
    }
#
    client.Stop();
    return ok ? 0 : 1;
}

