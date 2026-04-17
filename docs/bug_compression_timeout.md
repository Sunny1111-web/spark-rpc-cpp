# Bug Report: 启用压缩后客户端 RPC 调用超时

## 问题现象

当客户端在调用 `CallTyped` 或 `stub.xxx` 时，指定压缩方式为 `kZlib` 或 `kZstd`，会出现如下错误：

```
[Echo] call failed: rpc call timeout
```

而使用 `kNone`（不压缩）时，调用完全正常。

---

## 根因分析

### 核心 Bug：帧头与 Body 的压缩状态不一致

问题位于 `src/codec.cpp` 的 `MaybeCompress` 函数中：

```cpp
// 有问题的原始代码
bool MaybeCompress(CompressionType type, ...) {
    // 当 payload 小于压缩阈值（默认 1024 字节）时，直接跳过压缩
    // 但 type 变量未被修改，仍然是 kZlib/kZstd
    if (type == CompressionType::kNone || payload.size() < options.compression_threshold) {
        return true;  // ← 跳过了，但 type 还是 kZlib！
    }
    // 真正的压缩逻辑...
}
```

而调用方 `EncodeRequest` 会将**原始的**压缩类型写入帧头：

```cpp
header.compression = request.compression;  // 写入 kZlib
// ... 调用 BuildRequestBody -> MaybeCompress（实际跳过了压缩）
// 结果：帧头说是 kZlib，但 Body 是未压缩的原始数据
```

### 死亡链路

```
客户端:
  payload = "hello" (5字节) < 阈值(1024字节)
  MaybeCompress: 跳过压缩，Body 未压缩
  帧头写入: compression = kZlib  ← 谎言！
  Body 实际: 原始未压缩数据      ← 真相！
      ↓ 发出"谎言包"
服务端:
  DecodeFrame → 看到 compression = kZlib → 调用 zlib 解压
  解压失败（原始数据不是 zlib 格式）
  DecodeFrame 返回 false
  调用 conn->shutdown() 直接断连
      ↓
客户端:
  WaitFor(request_id, timeout) 等待回包
  服务端断连，回包永远不来
  等待超时 → 返回 "rpc call timeout"
```

---

## 调试过程

### 1. 初步怀疑：Zstd 未安装

最初怀疑是 Zstd 库未安装（`SPARK_RPC_HAS_ZSTD=0`）导致编译时禁用了 Zstd 支持。

**验证**：改用 `kZlib`（zlib 是项目的必选依赖，必定可用），问题依然复现。排除此假设。

### 2. GDB 调试定位

编译 Debug 版本进行 GDB 调试：

```bash
mkdir build_dbg && cd build_dbg
cmake .. -DCMAKE_BUILD_TYPE=Debug
make -j$(nproc)
gdb ./spark_rpc_bench_example_client
```

尝试按函数名打断点：
```gdb
(gdb) break sparkpush::rpc::`anonymous namespace'::MaybeCompress
# 失败：匿名命名空间内的函数符号名格式不同
```

改为按**行号**打断点（有效）：
```gdb
(gdb) break codec.cpp:57
(gdb) run 127.0.0.1 9000
```

断点命中后观察：
```gdb
(gdb) p type          # = kZlib (2)
(gdb) p payload.size()  # = 26，远小于 1024
(gdb) n               # 直接 return true，没有压缩！
```

**铁证**：`type=kZlib` 但数据未被压缩。

### 3. 服务端日志确认

服务端输出：
```
[rpc_server] decode frame failed: zlib decompress error code: -3
```

`-3` 对应 zlib 的 `Z_DATA_ERROR`，即输入数据不是合法的 zlib 格式。

完全证实了根因假设。

---

## 解决方案（方案 A + B）

### 方案 A：修复 `MaybeCompress`（治本）

**文件**：`src/codec.cpp`

将 `type` 参数改为**引用传递**。当因阈值不足跳过压缩时，将 `type` 回写为 `kNone`，确保帧头与 Body 的压缩状态始终一致：

```cpp
// 修复后：type 为引用，跳过压缩时同步降级帧头标记
bool MaybeCompress(CompressionType& type, const CodecOptions& options,
                   std::string& payload, std::string* error) {
    if (type == CompressionType::kNone) return true;
    if (payload.size() < options.compression_threshold) {
        type = CompressionType::kNone;  // ← 关键修复：帧头同步降级
        return true;
    }
    // ... 正常压缩逻辑
}
```

同时修改 `BuildRequestBody` / `BuildResponseBody`，通过输出参数 `actual_compression` 将实际压缩类型回传给 `EncodeRequest` / `EncodeResponse` 更新帧头：

```cpp
// EncodeRequest 中
CompressionType actual_compression = request.compression;
BuildRequestBody(request, options, body, actual_compression, error);
header.compression = actual_compression;  // 用真实值覆盖帧头
```

### 方案 B：服务端防御性容错（治标）

**文件**：`src/rpc_server.cpp`

当 `DecodeFrame` 失败时，不再直接 `conn->shutdown()`，而是先回复一个错误响应包，让客户端能得到明确的错误信息而非超时：

```cpp
if (!DecodeFrame(frame, options_, decoded, &error)) {
    // 帧头 header 已在上方成功解码，request_id 是可靠的
    RpcResponse err_resp;
    err_resp.request_id = header.request_id;  // 用真实 ID，客户端能精准唤醒等待线程
    err_resp.status_code = -1;
    err_resp.error_message = "server decode failed: " + error;
    std::string err_frame;
    if (EncodeResponse(err_resp, options_, err_frame, nullptr)) {
        conn->send(err_frame);  // 先告知客户端
    }
    conn->shutdown();  // 再关闭连接
    return;
}
```

> **为什么 `request_id` 不能为 0？**
> 客户端的 `Fulfill()` 通过 `request_id` 在 `pending_` 映射表中查找等待的线程。
> 若填 `0`，`pending_.find(0)` 找不到，错误响应会被静默丢弃，客户端仍然超时。
> 正确做法是使用 `header.request_id`（帧头解码已成功，ID 是可靠的）。

---

## 经验总结

| 维度 | 教训 |
|:--|:--|
| **协议设计** | 帧头的元数据必须与 Body 的实际状态严格一致，任何"优化跳过"必须同步更新元数据 |
| **GDB 调试** | 匿名命名空间函数难以按名打断点，应改用**行号断点** `break file.cpp:LINE` |
| **错误设计** | 服务端丢弃异常包时应先回复错误响应，避免让客户端陷入无意义的等待超时 |
| **错误 ID** | 回复错误响应时，必须使用真实的 `request_id`，否则客户端无法关联并唤醒等待线程 |
