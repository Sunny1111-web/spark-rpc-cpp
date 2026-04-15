# spark-rpc 自动序列化/泛型 Handler 设计

## 目标
- 业务侧不再接触原始 payload 字节串，统一在框架层完成反序列化与序列化。
- 保持现有协议、压缩、加密能力，不额外增加序列化次数。
- 客户端/服务端均提供类型安全的调用/注册接口。

## 关键改动概览
- **服务端泛型注册**：`RpcServer::RegisterHandlerTyped`，接收 `protobuf` 请求对象，返回 `protobuf` 响应对象，由框架自动反序列化/序列化。
- **客户端泛型调用**：`RpcClient::CallTyped` / `RpcClientCluster::CallTyped`，传入 `protobuf` 请求对象并自动反序列化响应。
- 底层协议/压缩/加密流程保持不变；心跳、负载均衡、注册发现等原有逻辑均兼容。

## 服务端处理流程（请求 → 响应）
文本时序（从收包到发包）：
```
TcpConnection -> OnMessage -> DecodeHeader/Frame
    -> HandleDecodedFrame
        -> HandleRequest (提交 worker 线程)
            -> 查找 handler（typed 或原始）
            -> typed: DeserializeMessage(request.payload)
            -> 业务 handler(req_msg -> resp_msg)
            -> SerializeMessage(resp_msg, request.serialization)
            -> EncodeResponse -> send
```

### RegisterHandlerTyped 原理
1. 编译期约束 `ReqMsg/RespMsg` 继承自 `google::protobuf::Message`。
2. 框架 lambda 负责：
   - 按 `request.serialization` 反序列化为 `ReqMsg`。
   - 调用业务 handler。
   - 将 `RespMsg` 序列化回 `response.payload`，沿用原请求的序列化/压缩/加密策略。
3. 若反序列化或业务返回失败，直接把错误填充到 `RpcResponse::error_message`，保持现有错误码约定。

## 客户端调用流程（类型化）
```
CallTyped -> CallMessage -> SerializeMessage(request_msg)
    -> EncodeRequest/发送
    -> 等待响应 / DecodeFrame
    -> DeserializeMessage(resp.payload, serialization)
```
`RpcClientCluster::CallTyped` 先用 `ServiceRegistry + LoadBalancer` 选点，再复用/创建子 `RpcClient` 完成上述流程。

## 兼容性与性能
- 未改变传输协议、压缩/加密逻辑，序列化次数不变，因此性能影响可忽略（仅增加一次模板/检查）。
- 老的 `RegisterHandler` / `Call(RpcRequest)` 依然可用，可逐步迁移。

## 使用示例
### 服务端注册
```cpp
server.RegisterHandlerTyped<EchoRequest, EchoReply>(
    "EchoService", "Echo",
    [](const EchoRequest& req, EchoReply& resp, std::string* err) {
        resp.set_payload(req.payload());
        return true;
    });
```

### 客户端调用
```cpp
EchoRequest req;
req.set_payload("hello");
EchoReply resp;
client.CallTyped("EchoService", "Echo", req, resp,
                 SerializationType::kProtobuf,
                 CompressionType::kNone,
                 EncryptionType::kNone,
                 3000, nullptr);
```

## 后续可选增强
- 预注册原型对象/工厂，减少消息构造成本或支持 arena 分配。
- 统一错误码/状态码规范，区分反序列化失败、业务失败、编码失败。
- 增加监控钩子（耗时、QPS、错误分布）用于观测。


