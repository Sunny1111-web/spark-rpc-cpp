#include "spark_rpc/protocol.h"

#include <arpa/inet.h>
#include <cstring>

namespace sparkpush::rpc {

namespace {

// 写入 16 位无符号整数（网络字节序）
void WriteUint16(uint16_t value, std::string& out) {
    uint16_t be = htons(value);
    out.append(reinterpret_cast<const char*>(&be), sizeof(be));
}

// 写入 32 位无符号整数（网络字节序）
void WriteUint32(uint32_t value, std::string& out) {
    uint32_t be = htonl(value);
    out.append(reinterpret_cast<const char*>(&be), sizeof(be));
}

// 写入 64 位无符号整数（网络字节序）
void WriteUint64(uint64_t value, std::string& out) {
    uint64_t be = htobe64(value);
    out.append(reinterpret_cast<const char*>(&be), sizeof(be));
}

// 读取 16 位无符号整数
uint16_t ReadUint16(const char* data) {
    uint16_t be;
    std::memcpy(&be, data, sizeof(be));
    return ntohs(be);
}

// 读取 32 位无符号整数
uint32_t ReadUint32(const char* data) {
    uint32_t be;
    std::memcpy(&be, data, sizeof(be));
    return ntohl(be);
}

// 读取 64 位无符号整数
uint64_t ReadUint64(const char* data) {
    uint64_t be;
    std::memcpy(&be, data, sizeof(be));
    return be64toh(be);
}

}  // namespace

// 按协议字段顺序编码帧头
bool EncodeHeader(const FrameHeader& header, std::string& out) {
    out.clear();
    out.reserve(FrameHeader::kEncodedSize);
    WriteUint16(header.magic, out);
    out.push_back(static_cast<char>(header.version));
    out.push_back(static_cast<char>(header.flags));
    out.push_back(static_cast<char>(header.message_type));
    out.push_back(static_cast<char>(header.serialization));
    out.push_back(static_cast<char>(header.compression));
    out.push_back(static_cast<char>(header.encryption));
    WriteUint64(header.request_id, out);
    WriteUint32(header.body_length, out);
    WriteUint32(header.checksum, out);
    WriteUint32(header.reserved, out);
    return out.size() == FrameHeader::kEncodedSize;
}

// 从二进制缓冲区解析帧头，长度不足立即返回 false
bool DecodeHeader(const std::string& data, FrameHeader& header) {
    if (data.size() < FrameHeader::kEncodedSize) {
        return false;
    }
    const char* p = data.data();
    header.magic = ReadUint16(p);
    header.version = static_cast<uint8_t>(*(p + 2));
    header.flags = static_cast<uint8_t>(*(p + 3));
    header.message_type = static_cast<MessageType>(*(p + 4));
    header.serialization = static_cast<SerializationType>(*(p + 5));
    header.compression = static_cast<CompressionType>(*(p + 6));
    header.encryption = static_cast<EncryptionType>(*(p + 7));
    header.request_id = ReadUint64(p + 8);
    header.body_length = ReadUint32(p + 16);
    header.checksum = ReadUint32(p + 20);
    header.reserved = ReadUint32(p + 24);
    return true;
}

}  // namespace sparkpush::rpc

