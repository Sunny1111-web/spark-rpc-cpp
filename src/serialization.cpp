#include "spark_rpc/serialization.h"

#include <google/protobuf/util/json_util.h>

namespace sparkpush::rpc {

// protobuf 二进制序列化
bool ProtobufSerializer::Serialize(const google::protobuf::Message& message, std::string& out, std::string* error) const {
    if (!message.SerializeToString(&out)) {
        if (error != nullptr) {
            *error = "protobuf serialize failed";
        }
        return false;
    }
    return true;
}

// protobuf 二进制反序列化
bool ProtobufSerializer::Deserialize(const std::string& data, google::protobuf::Message& message, std::string* error) const {
    if (!message.ParseFromArray(data.data(), static_cast<int>(data.size()))) {
        if (error != nullptr) {
            *error = "protobuf parse failed";
        }
        return false;
    }
    return true;
}

// protobuf -> JSON 序列化
bool JsonSerializer::Serialize(const google::protobuf::Message& message, std::string& out, std::string* error) const {
    google::protobuf::util::JsonPrintOptions opts;
    opts.always_print_primitive_fields = true;
    opts.preserve_proto_field_names = true;
    auto status = google::protobuf::util::MessageToJsonString(message, &out, opts);
    if (!status.ok()) {
        if (error != nullptr) {
            *error = status.ToString();
        }
        return false;
    }
    return true;
}

// JSON -> protobuf 反序列化
bool JsonSerializer::Deserialize(const std::string& data, google::protobuf::Message& message, std::string* error) const {
    google::protobuf::util::JsonParseOptions opts;
    opts.ignore_unknown_fields = true;
    auto status = google::protobuf::util::JsonStringToMessage(data, &message, opts);
    if (!status.ok()) {
        if (error != nullptr) {
            *error = status.ToString();
        }
        return false;
    }
    return true;
}

// 获取对应序列化器实例
const Serializer& GetSerializer(SerializationType type) {
    static ProtobufSerializer protobuf_serializer;
    static JsonSerializer json_serializer;
    switch (type) {
    case SerializationType::kJson:
        return json_serializer;
    case SerializationType::kProtobuf:
    default:
        return protobuf_serializer;
    }
}

// 便捷序列化封装
bool SerializeMessage(const google::protobuf::Message& message, SerializationType type, std::string& out, std::string* error) {
    return GetSerializer(type).Serialize(message, out, error);
}

// 便捷反序列化封装
bool DeserializeMessage(const std::string& data, SerializationType type, google::protobuf::Message& message, std::string* error) {
    return GetSerializer(type).Deserialize(data, message, error);
}

}  // namespace sparkpush::rpc

