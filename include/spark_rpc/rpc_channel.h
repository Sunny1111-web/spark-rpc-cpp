#pragma once
#include <memory>

#include <google/protobuf/service.h>

#include "spark_rpc/rpc_client.h"
#include "spark_rpc/rpc_controller.h"

namespace sparkpush::rpc{

class RpcChannel : public ::google::protobuf::RpcChannel {
public:
    explicit RpcChannel(RpcClient* client);

    virtual void CallMethod(const google::protobuf::MethodDescriptor* method,
                            google::protobuf::RpcController* controller,
                            const google::protobuf::Message *request,
                            google::protobuf::Message *response,
                            google::protobuf::Closure *done) override;
private:
    RpcClient* client_;
};

} // namespace sparkpush::rpc