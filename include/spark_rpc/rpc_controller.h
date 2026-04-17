#pragma once
#include <string>
#include <google/protobuf/service.h>

#include "spark_rpc/protocol.h"

namespace sparkpush::rpc {

class RpcController : public google::protobuf::RpcController {
public:
    explicit RpcController() = default;

    void Reset() override {
        // 重置错误状态
        is_failed_ = false;
        errmsg_.clear();
        // 同时将所有调用参数恢复为默认值，确保复用 controller 时不携带上次的配置
        serialization_ = SerializationType::kProtobuf;
        compression_ = CompressionType::kNone;
        encryption_ = EncryptionType::kNone;
        timeout_ms_ = 3000;
    }

    bool Failed() const override {
        return is_failed_;
    }

    std::string ErrorText() const override {
        return errmsg_;
    }

    void SetFailed(const std::string& reason) override {
        is_failed_ = true;
        errmsg_ = reason;
    }

    void StartCancel() override {}
    bool IsCanceled() const override { return false; }
    void NotifyOnCancel(google::protobuf::Closure* callback) override {}

    RpcController& SetSerialization(SerializationType t) {
        serialization_ = t;
        return *this;
    }

    RpcController& SetCompression(CompressionType t) {
        compression_ = t;
        return *this;
    }

    RpcController& SetEncryption(EncryptionType t) {
        encryption_ = t;
        return *this;
    }

    RpcController& SetTimeout(uint32_t ms) {
        timeout_ms_ = ms;
        return *this;
    }

private:
    friend class RpcChannel;
    sparkpush::rpc::SerializationType serialization_ = sparkpush::rpc::SerializationType::kProtobuf;
    sparkpush::rpc::CompressionType compression_ = sparkpush::rpc::CompressionType::kNone;
    sparkpush::rpc::EncryptionType encryption_ = sparkpush::rpc::EncryptionType::kNone;
    uint32_t timeout_ms_ = 3000;    
    bool is_failed_ = false;
    std::string errmsg_;
};

} // namespace sparkpush::rpc