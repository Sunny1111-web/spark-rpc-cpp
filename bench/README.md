# 性能测试

```
# 使用相同的server端
./spark_rpc_bench_server 9000 4 4

客户端：
./spark_rpc_bench_multi  127.0.0.1 9000 8 100000
Elapsed: 24416.5 ms, QPS: 32764.8, Avg latency: 0.0305206 ms

./spark_rpc_bench_multi  127.0.0.1 9000 4 100000
Elapsed: 7257.22 ms, QPS: 27558.8, Avg latency: 0.0362861 ms


 ./spark_rpc_bench_async 127.0.0.1 9000 4 50000  8
Elapsed: 4767.64 ms, QPS: 41949.5, Avg latency: 0.0238382 ms
```

## 示例说明（Echo + EchoMeta）

- 服务器端：`bench_server.cpp` 使用 `RegisterHandlerTyped` 自动反序列化/序列化。
  - `Echo(service=EchoService, method=Echo)`: 简单回声。
  - `EchoMeta(service=EchoService, method=EchoMeta)`: 回声并返回 size，可选 uppercase。
- 客户端：
  - `spark_rpc_bench` 通过 `CallTyped` 进行同步压测，并在结束后示例调用一次 `EchoMeta`。
  - `spark_rpc_bench_multi` 多线程压测使用 `CallTyped`。

请求/响应类型参考 `proto/echo.proto`，默认序列化为 protobuf，压缩/加密默认关闭，可按需更改参数。

## 负载均衡示例（快速演示）

若同时启动多个 `spark_rpc_bench_server`（如端口 9000 与 9001），可用内存 registry + 轮询负载均衡器进行分发验证：

```cpp
#include "spark_rpc/rpc_client.h"
#include "spark_rpc/load_balancer.h"
#include "spark_rpc/registry.h"
#include "echo.pb.h"
using namespace sparkpush::rpc;

int main() {
    ServiceRegistry registry;
    registry.Register("EchoService", {"127.0.0.1", 9000});
    registry.Register("EchoService", {"127.0.0.1", 9001});

    RoundRobinLoadBalancer lb;
    CodecOptions options;
    RpcClientCluster cluster(registry, lb, options);

    bench::EchoRequest req;
    req.set_payload("hello lb");
    bench::EchoReply resp;
    std::string err;
    if (cluster.CallTyped("EchoService", "Echo", req, resp,
                          SerializationType::kProtobuf,
                          CompressionType::kNone,
                          EncryptionType::kNone,
                          3000, &err)) {
        printf("[Echo lb] payload=%s\n", resp.payload().c_str());
    } else {
        fprintf(stderr, "[Echo lb] failed: %s\n", err.c_str());
    }
    return 0;
}
```

可将以上示例临时编译为自定义可执行文件，或在现有 bench 程序中替换调用逻辑以验证轮询分发效果。
