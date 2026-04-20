# Spark-RPC

<p align="center">
  <img src="https://img.shields.io/badge/Language-C++17-blue.svg" alt="Language">
  <img src="https://img.shields.io/badge/Platform-Linux-lightgrey.svg" alt="Platform">
  <img src="https://img.shields.io/badge/License-MIT-green.svg" alt="License">
</p>

A lightweight, high-performance, and modern C++17 RPC framework based on `muduo` networking library. It features dynamic service discovery via Etcd, robust data compression, and typesafe handler registration.

[**中文文档 (Chinese)**](#中文说明) | [**English Document**](#english-document)

---

## English Document

### 🚀 Features

* **High Performance**: Built on top of the battle-tested `muduo` non-blocking network library with a thread-pool for worker threads.
* **Modern C++17**: Typesafe operations, `std::future`/`std::promise` for async calls, and elegant handler registrations.
* **Serialization**: Out-of-the-box support for Protocol Buffers (protobuf).
* **Service Discovery**: Built-in HTTP-based Etcd service registry and discovery logic, supporting dynamic clusters.
* **Load Balancing**: Multiple load-balancing strategies out of the box (e.g., Round Robin, Random).
* **Compression & Encryption**: Support for `Zlib` / `Zstd` data compression and `OpenSSL` payload encryption.
* **Generic Typed Handlers**: Easy-to-use API (`RegisterHandlerTyped`, `CallTyped`) hiding the complexity of serialization.

### 🛠 Dependencies

* `CMake` (>= 3.14)
* `protobuf` (Google Protocol Buffers)
* `muduo` (Network library. The project supports system native or bundled `muduo`)
* `OpenSSL` (For crypto functionality)
* `zlib` / `zstd` (Optional, for payload compression)

### 📦 Build 

```bash
mkdir build && cd build
cmake .. -DSPARK_RPC_ENABLE_BENCH=ON -DSPARK_RPC_ENABLE_ETCD=ON
make -j$(nproc)
```

Depending on your environment, you might want to use the bundled muduo:
```bash
cmake .. -DSPARK_RPC_USE_BUNDLED_MUDUO=ON
```

### 🎯 Quick Start

#### 1. Server Example
```cpp
RpcServer server(&loop, InetAddress(8000), 4); // 4 worker threads

// Register a typesafe handler
server.RegisterHandlerTyped<EchoRequest, EchoReply>(
    "EchoService", "Echo",
    [](const EchoRequest& req, EchoReply& resp, std::string* err) {
        resp.set_payload(req.payload());
        return true; // Success
    });

server.Start();
loop.loop();
```

#### 2. Client Example
```cpp
RpcClient client(&loop, InetAddress("127.0.0.1", 8000));
client.Connect();

EchoRequest req;
req.set_payload("hello from spark-rpc");
EchoReply resp;

// Synchronous typesafe call
bool ok = client.CallTyped("EchoService", "Echo", req, resp, 
                           SerializationType::kProtobuf, 
                           CompressionType::kNone, 
                           EncryptionType::kNone, 
                           3000, nullptr);
if (ok) {
    std::cout << "Response: " << resp.payload() << std::endl;
}
```

### 🤝 Acknowledgement
The initial baseline of this project was derived from an anonymous open-source implementation. Upon that foundation, significant refactoring, optimizations, and new features (like Etcd service discovery, generic handlers, and modern C++17 adaptations) have been extensively developed by the current maintainer. Deepest thanks to the unknown original author for paving the way.

---

## 中文说明

**Spark-RPC** 是一个轻量级、高性能的现代 C++17 RPC 框架，基于优秀的异步网络库 `muduo` 构建。它提供对 Etcd 的原生服务发现支持，支持多种数据压缩和加密选项，并提供高度类型安全的接口。

### 🚀 核心特性

* **高性能底座**: 基于成熟的 `muduo` 非阻塞网络库，配合业务线程池，轻松应对高并发场景。
* **现代 C++17 设计**: 充分利用 C++17 特性，极简的泛型 Handler 注册和类型安全的客户端调用接口。
* **数据序列化**: 默认完美支持 Protocol Buffers。
* **高可用集群/服务发现**: 核心内置了基于 HTTP 的轻量级 Etcd 注册中心支持（无需引入笨重的 gRPC Client），支持微服务节点动态上下线感知。
* **负载均衡**: 客户端集群支持常见的负载均衡策略。
* **数据压缩与加密**: 原生支持 `Zlib` 与 `Zstd` 算法的压缩，并整合 `OpenSSL` 支持传输数据安全加密。
* **自动序列化**: 开发侧无需手动拆解 payload，框架自动在底层完成报文反序列化及组装。

### 🛠 环境依赖

* `CMake` (>= 3.14)
* `protobuf` 
* `muduo` 
* `OpenSSL`
* `zlib` / `zstd`

### 📦 编译构建

```bash
mkdir build && cd build
cmake .. -DSPARK_RPC_ENABLE_BENCH=ON -DSPARK_RPC_ENABLE_ETCD=ON
make -j$(nproc)
```
如果当前系统未提供 muduo：
```bash
cmake .. -DSPARK_RPC_USE_BUNDLED_MUDUO=ON
```

### 🎯 快速示例

框架提供了开箱即用的类型安全接口：

**服务端注册**
```cpp
server.RegisterHandlerTyped<EchoRequest, EchoReply>(
    "EchoService", "Echo",
    [](const EchoRequest& req, EchoReply& resp, std::string* err) {
        resp.set_payload(req.payload());
        return true;
    });
```

**客户端调用**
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

### 目录结构

* `/include`: 头文件暴露层
* `/src`: 框架具体实现
* `/proto`: 内置及 Benchmark 测试用 Proto 模型
* `/bench`: 基准测试、样例程序与联调工具
* `/docs`: 架构与设计文档

### 🤝 致谢与声明
本项目的早期基础骨架最初来源于网络或他处的开源/学习代码，因原发布出处与原作者目前已难以考察，在此对未知的原作者表示由衷的敬意与感谢！
在基于原骨架的基础上，当前维护者进行了大量重构与深度优化，自主研发并新增了包括但不限于：Etcd 服务发现机制、泛型注册与类型安全调用API、全链路自动装箱与序列化、CMake 架构重组等多项核心特性。如原作者或知情人士看到，欢迎随时通过 Issue 沟通补充署名。

### License (开源协议)
This project is licensed under the MIT License.
