#include "spark_rpc/codec.h"

#include <arpa/inet.h>
#include <zlib.h>

#include <cstring>
#include <string>
#include <string_view>
#include <utility>

#include "spark_rpc/compression.h"
#include "spark_rpc/crypto.h"
#include "spark_rpc/protocol.h"

namespace sparkpush::rpc {

namespace {

// 以网络字节序写入 16 位整数
void WriteUint16(uint16_t value, std::string& out) {
    uint16_t be = htons(value);
    out.append(reinterpret_cast<const char*>(&be), sizeof(be));
}

// 以网络字节序写入 32 位整数
void WriteUint32(uint32_t value, std::string& out) {
    uint32_t be = htonl(value);
    out.append(reinterpret_cast<const char*>(&be), sizeof(be));
}

// 写入有符号 32 位整数
void WriteInt32(int32_t value, std::string& out) {
    WriteUint32(static_cast<uint32_t>(value), out);
}

// 从字节数组读取 16 位整数
uint16_t ReadUint16(const char* data) {
    uint16_t be;
    std::memcpy(&be, data, sizeof(be));
    return ntohs(be);
}

// 从字节数组读取 32 位整数
uint32_t ReadUint32(const char* data) {
    uint32_t be;
    std::memcpy(&be, data, sizeof(be));
    return ntohl(be);
}

// 从字节数组读取有符号 32 位整数
int32_t ReadInt32(const char* data) {
    return static_cast<int32_t>(ReadUint32(data));
}

// 按需压缩：未达到阈值或类型为 None 时直接跳过
// type 为引用：若因阈值不足而跳过压缩，会将 type 降级回 kNone，
// 确保帧头的压缩标记与 Body 的实际状态始终一致，防止接收方解压失败
bool MaybeCompress(CompressionType& type, const CodecOptions& options, std::string& payload, std::string* error) {
    if (type == CompressionType::kNone) {
        return true;
    }
    if (payload.size() < options.compression_threshold) {
        // 数据量不足阈值，跳过压缩并将 type 降级为 kNone
        type = CompressionType::kNone;
        return true;
    }
    std::string compressed;
    if (!Compress(type, payload, compressed, options.compression_level, error)) {
        return false;
    }
    payload.swap(compressed);
    return true;
}

// 按需加密：校验 key/iv 并调用指定算法
bool EncryptIfNeeded(EncryptionType type, const CodecOptions& options, std::string& body, std::string* error) {
    if (type == EncryptionType::kNone) {
        return true;
    }
    if (options.aes_key.empty() || options.aes_iv.empty()) {
        if (error != nullptr) {
            *error = "encryption key/iv is empty";
        }
        return false;
    }
    std::string encrypted;
    if (!Encrypt(type, options.aes_key, options.aes_iv, body, encrypted, error)) {
        return false;
    }
    body.swap(encrypted);
    return true;
}

// 按需解密，缺少 key/iv 时直接报错
bool DecryptIfNeeded(EncryptionType type, const CodecOptions& options, std::string& body, std::string* error) {
    if (type == EncryptionType::kNone) {
        return true;
    }
    if (options.aes_key.empty() || options.aes_iv.empty()) {
        if (error != nullptr) {
            *error = "encryption key/iv is empty";
        }
        return false;
    }
    std::string decrypted;
    if (!Decrypt(type, options.aes_key, options.aes_iv, body, decrypted, error)) {
        return false;
    }
    body.swap(decrypted);
    return true;
}

// 按需解压缩
bool MaybeDecompress(CompressionType type, std::string& payload, std::string* error) {
    if (type == CompressionType::kNone) {
        return true;
    }
    std::string decompressed;
    if (!Decompress(type, payload, decompressed, error)) {
        return false;
    }
    payload.swap(decompressed);
    return true;
}

// 计算 CRC32 校验值
uint32_t ComputeChecksum(const std::string& body) {
    return static_cast<uint32_t>(crc32(0, reinterpret_cast<const Bytef*>(body.data()), body.size()));
}

// 构建请求帧体：写入长度字段 + 具体字符串 + 负载
// actual_compression 输出参数：返回实际发生的压缩类型（可能因阈值被降级为 kNone）
// 设计原则：先将所有字段（元数据头 + payload）打包为完整明文 body，
// 再对整个 body 统一压缩，与解码侧对整体 body 解压的逻辑完全对称。
bool BuildRequestBody(const RpcRequest& request, const CodecOptions& options, std::string& body,
                      CompressionType& actual_compression, std::string* error) {
    if (request.service.size() > 0xFFFF || request.method.size() > 0xFFFF || request.route_key.size() > 0xFFFF) {
        if (error != nullptr) {
            *error = "service/method/route too long";
        }
        return false;
    }

    // 第一步：将所有字段打包为完整明文 body
    body.clear();
    body.reserve(2 + 2 + 2 + 4 + request.service.size() + request.method.size() + request.route_key.size() + request.payload.size());
    WriteUint16(static_cast<uint16_t>(request.service.size()), body);
    WriteUint16(static_cast<uint16_t>(request.method.size()), body);
    WriteUint16(static_cast<uint16_t>(request.route_key.size()), body);
    WriteUint32(request.timeout_ms, body);
    body.append(request.service);
    body.append(request.method);
    body.append(request.route_key);
    body.append(request.payload);

    // 第二步：对整个 body 统一压缩（含元数据头与 payload）
    // 解码侧在 DecodeAndVerify 中对整体 body 解压，两侧逻辑完全对称
    actual_compression = request.compression;
    if (!MaybeCompress(actual_compression, options, body, error)) {
        return false;
    }
    return true;
}

// 构建响应帧体：状态码 + 错误消息 + 负载
// actual_compression 输出参数：返回实际发生的压缩类型（可能因阈值被降级为 kNone）
// 设计原则：先将所有字段（状态码 + 错误消息 + payload）打包为完整明文 body，
// 再对整个 body 统一压缩，与解码侧对整体 body 解压的逻辑完全对称。
bool BuildResponseBody(const RpcResponse& response, const CodecOptions& options, std::string& body,
                       CompressionType& actual_compression, std::string* error) {
    if (response.error_message.size() > 0xFFFF) {
        if (error != nullptr) {
            *error = "error message too long";
        }
        return false;
    }

    // 第一步：将所有字段打包为完整明文 body
    body.clear();
    body.reserve(4 + 2 + response.error_message.size() + response.payload.size());
    WriteInt32(response.status_code, body);
    WriteUint16(static_cast<uint16_t>(response.error_message.size()), body);
    body.append(response.error_message);
    body.append(response.payload);

    // 第二步：对整个 body 统一压缩
    actual_compression = response.compression;
    if (!MaybeCompress(actual_compression, options, body, error)) {
        return false;
    }
    return true;
}

// 解析请求帧体，填充 RpcRequest
bool ParseRequestBody(const FrameHeader& header, std::string& body, RpcRequest& request, std::string* error) {
    if (body.size() < 10) {
        if (error != nullptr) {
            *error = "request body too short";
        }
        return false;
    }
    const char* p = body.data();
    uint16_t service_len = ReadUint16(p);
    uint16_t method_len = ReadUint16(p + 2);
    uint16_t route_len = ReadUint16(p + 4);
    uint32_t timeout_ms = ReadUint32(p + 6);
    size_t offset = 10;
    if (offset + service_len + method_len + route_len > body.size()) {
        if (error != nullptr) {
            *error = "request body length mismatch";
        }
        return false;
    }
    request.request_id = header.request_id;
    request.serialization = header.serialization;
    request.compression = header.compression;
    request.encryption = header.encryption;
    request.timeout_ms = timeout_ms;
    request.service.assign(body.data() + offset, service_len);
    offset += service_len;
    request.method.assign(body.data() + offset, method_len);
    offset += method_len;
    request.route_key.assign(body.data() + offset, route_len);
    offset += route_len;
    request.payload.assign(body.data() + offset, body.size() - offset);
    return true;
}

// 解析响应帧体，填充 RpcResponse
bool ParseResponseBody(const FrameHeader& header, std::string& body, RpcResponse& response, std::string* error) {
    if (body.size() < 6) {
        if (error != nullptr) {
            *error = "response body too short";
        }
        return false;
    }
    int32_t status_code = ReadInt32(body.data());
    uint16_t error_len = ReadUint16(body.data() + 4);
    size_t offset = 6;
    if (offset + error_len > body.size()) {
        if (error != nullptr) {
            *error = "response body length mismatch";
        }
        return false;
    }
    response.request_id = header.request_id;
    response.serialization = header.serialization;
    response.compression = header.compression;
    response.encryption = header.encryption;
    response.status_code = status_code;
    response.error_message.assign(body.data() + offset, error_len);
    offset += error_len;
    response.payload.assign(body.data() + offset, body.size() - offset);
    return true;
}

// 统一解码入口：校验长度、魔数、CRC，并按消息类型分发
bool DecodeAndVerify(const std::string& frame, const CodecOptions& options, DecodedFrame& decoded, std::string* error) {
    if (frame.size() < FrameHeader::kEncodedSize) {
        if (error != nullptr) {
            *error = "frame too short";
        }
        return false;
    }
    FrameHeader header;
    if (!DecodeHeader(frame.substr(0, FrameHeader::kEncodedSize), header)) {
        if (error != nullptr) {
            *error = "decode header failed";
        }
        return false;
    }
    if (header.magic != 0x5250) {
        if (error != nullptr) {
            *error = "magic mismatch";
        }
        return false;
    }
    if (frame.size() < FrameHeader::kEncodedSize + header.body_length) {
        if (error != nullptr) {
            *error = "frame length mismatch";
        }
        return false;
    }
    std::string body(frame.data() + FrameHeader::kEncodedSize, header.body_length);
    uint32_t crc = ComputeChecksum(body);
    if (crc != header.checksum) {
        if (error != nullptr) {
            *error = "checksum mismatch";
        }
        return false;
    }
    if (!DecryptIfNeeded(header.encryption, options, body, error)) {
        return false;
    }
    switch (header.message_type) {
    case MessageType::kRequest:
        decoded.type = MessageType::kRequest;
        if (!MaybeDecompress(header.compression, body, error)) {
            return false;
        }
        return ParseRequestBody(header, body, decoded.request, error);
    case MessageType::kResponse:
        decoded.type = MessageType::kResponse;
        if (!MaybeDecompress(header.compression, body, error)) {
            return false;
        }
        return ParseResponseBody(header, body, decoded.response, error);
    case MessageType::kHeartbeat:
        decoded.type = MessageType::kHeartbeat;
        decoded.response.request_id = header.request_id;
        return true;
    default:
        if (error != nullptr) {
            *error = "unknown message type";
        }
        return false;
    }
}

}  // namespace

// 编码 RPC 请求，自动压缩/加密并填充帧头
bool EncodeRequest(const RpcRequest& request, const CodecOptions& options, std::string& frame, std::string* error) {
    FrameHeader header;
    header.message_type = MessageType::kRequest;
    header.serialization = request.serialization;
    header.compression = request.compression;
    header.encryption = request.encryption;
    header.request_id = request.request_id;

    std::string body;
    CompressionType actual_compression = request.compression;
    if (!BuildRequestBody(request, options, body, actual_compression, error)) {
        return false;
    }
    // 用实际压缩类型更新帧头（可能因阈值被降级为 kNone）
    header.compression = actual_compression;
    if (!EncryptIfNeeded(header.encryption, options, body, error)) {
        return false;
    }
    header.body_length = static_cast<uint32_t>(body.size());
    header.checksum = ComputeChecksum(body);

    std::string header_buf;
    if (!EncodeHeader(header, header_buf)) {
        if (error != nullptr) {
            *error = "encode header failed";
        }
        return false;
    }
    frame.clear();
    frame.reserve(header_buf.size() + body.size());
    frame.append(header_buf);
    frame.append(body);
    return true;
}

// 编码 RPC 响应
bool EncodeResponse(const RpcResponse& response, const CodecOptions& options, std::string& frame, std::string* error) {
    FrameHeader header;
    header.message_type = MessageType::kResponse;
    header.serialization = response.serialization;
    header.compression = response.compression;
    header.encryption = response.encryption;
    header.request_id = response.request_id;

    std::string body;
    CompressionType actual_compression = response.compression;
    if (!BuildResponseBody(response, options, body, actual_compression, error)) {
        return false;
    }
    // 用实际压缩类型更新帧头（可能因阈值被降级为 kNone）
    header.compression = actual_compression;
    if (!EncryptIfNeeded(header.encryption, options, body, error)) {
        return false;
    }
    header.body_length = static_cast<uint32_t>(body.size());
    header.checksum = ComputeChecksum(body);

    std::string header_buf;
    if (!EncodeHeader(header, header_buf)) {
        if (error != nullptr) {
            *error = "encode header failed";
        }
        return false;
    }
    frame.clear();
    frame.reserve(header_buf.size() + body.size());
    frame.append(header_buf);
    frame.append(body);
    return true;
}

// 解码帧视图为结构化结果
bool DecodeFrame(std::string_view frame_view, const CodecOptions& options, DecodedFrame& decoded, std::string* error) {
    std::string frame(frame_view.data(), frame_view.size());
    return DecodeAndVerify(frame, options, decoded, error);
}

}  // namespace sparkpush::rpc

