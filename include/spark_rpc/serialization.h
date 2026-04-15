#pragma once

#include <string>

#include <google/protobuf/message.h>

#include "spark_rpc/protocol.h"

namespace sparkpush::rpc {

class Serializer {
public:
    virtual ~Serializer() = default;
    // 将 protobuf Message 序列化为字符串
    virtual bool Serialize(const google::protobuf::Message& message, std::string& out, std::string* error) const = 0;
    // 从字符串反序列化为 protobuf Message
    virtual bool Deserialize(const std::string& data, google::protobuf::Message& message, std::string* error) const = 0;
};

class ProtobufSerializer final : public Serializer {
public:
    // protobuf 二进制序列化
    bool Serialize(const google::protobuf::Message& message, std::string& out, std::string* error) const override;
    // protobuf 反序列化
    bool Deserialize(const std::string& data, google::protobuf::Message& message, std::string* error) const override;
};

class JsonSerializer final : public Serializer {
public:
    // protobuf -> JSON
    bool Serialize(const google::protobuf::Message& message, std::string& out, std::string* error) const override;
    // JSON -> protobuf
    bool Deserialize(const std::string& data, google::protobuf::Message& message, std::string* error) const override;
};

// 根据序列化类型返回对应实现
const Serializer& GetSerializer(SerializationType type);

// 便捷封装：序列化 / 反序列化
bool SerializeMessage(const google::protobuf::Message& message, SerializationType type, std::string& out, std::string* error);

bool DeserializeMessage(const std::string& data, SerializationType type, google::protobuf::Message& message, std::string* error);

}  // namespace sparkpush::rpc

