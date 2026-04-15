#pragma once

#include <cstdint>
#include <string>

namespace sparkpush::rpc {

// 消息类型：请求、响应、心跳
enum class MessageType : uint8_t {
    kRequest = 0,
    kResponse = 1,
    kHeartbeat = 2,
};

// 序列化方式：protobuf 或 JSON
enum class SerializationType : uint8_t {
    kProtobuf = 0,
    kJson = 1,
};

// 压缩算法类型
enum class CompressionType : uint8_t {
    kNone = 0,
    kZlib = 1,
    kZstd = 2,
};

// 加密算法类型
enum class EncryptionType : uint8_t {
    kNone = 0,
    kAesGcm = 1,
};

// 统一的帧头，网络传输时按固定顺序编码
struct FrameHeader {
    uint16_t magic{0x5250};                            // 协议魔数 'RP'，用于快速校验
    uint8_t version{1};                               // 协议版本，兼容升级预留
    uint8_t flags{0};                                 // 预留标志位，当前未用
    MessageType message_type{MessageType::kRequest};  // 消息类型：请求/响应/心跳
    SerializationType serialization{SerializationType::kProtobuf};  // 序列化方式
    CompressionType compression{CompressionType::kNone};            // 压缩方式
    EncryptionType encryption{EncryptionType::kNone};              // 加密方式
    uint64_t request_id{0};                           // 请求唯一 ID，贯穿请求响应
    uint32_t body_length{0};                          // 帧体长度（字节）
    uint32_t checksum{0};                             // 帧体 CRC32 校验
    uint32_t reserved{0};                             // 预留字段，便于扩展

    // 2 (magic) + 6 字节的单字节字段 + 8 (request_id) + 4 (body_length) + 4 (checksum) + 4 (reserved)
    static constexpr size_t kEncodedSize = 2 + 6 + 8 + 4 + 4 + 4;
};

// 请求载荷结构
struct RpcRequest {
    uint64_t request_id{0};                                 // 请求 ID
    std::string service;                                    // 服务名
    std::string method;                                     // 方法名
    std::string route_key;                                  // 路由键（可选）
    std::string payload;                                    // 序列化后的请求体
    uint32_t timeout_ms{3000};                              // 超时毫秒数
    SerializationType serialization{SerializationType::kProtobuf};  // 序列化方式
    CompressionType compression{CompressionType::kNone};            // 压缩方式
    EncryptionType encryption{EncryptionType::kNone};              // 加密方式
};

// 响应载荷结构
struct RpcResponse {
    uint64_t request_id{0};                                 // 对应的请求 ID
    int32_t status_code{0};                                 // 业务状态码，0 表示成功
    std::string error_message;                              // 错误描述（失败时）
    std::string payload;                                    // 序列化后的响应体
    SerializationType serialization{SerializationType::kProtobuf};  // 序列化方式
    CompressionType compression{CompressionType::kNone};            // 压缩方式
    EncryptionType encryption{EncryptionType::kNone};              // 加密方式
};

// 将帧头编码成网络字节序缓冲区
bool EncodeHeader(const FrameHeader& header, std::string& out);

// 从网络缓冲区解码帧头
bool DecodeHeader(const std::string& data, FrameHeader& header);

}  // namespace sparkpush::rpc

