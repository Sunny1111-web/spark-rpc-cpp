#include <iostream>

#include "spark_rpc/rpc_channel.h"

namespace sparkpush::rpc {

RpcChannel::RpcChannel(RpcClient* client) : client_(client)
{
    
}

void RpcChannel::CallMethod(const google::protobuf::MethodDescriptor *method,
                            google::protobuf::RpcController *controller,
                            const google::protobuf::Message *request,
                            google::protobuf::Message *response,
                            google::protobuf::Closure *done)
{
    std::string service_name = method->service()->name();
    std::string method_name = method->name();
    std::string error;

    sparkpush::rpc::RpcController* cntl = dynamic_cast<sparkpush::rpc::RpcController*>(controller);

    auto ser = cntl ? cntl->serialization_ : SerializationType::kProtobuf;
    auto comp = cntl ? cntl->compression_ : CompressionType::kNone;
    auto enc = cntl ? cntl->encryption_ : EncryptionType::kNone;
    auto timeout = cntl ? cntl->timeout_ms_ : 3000;   

    bool ok = client_->CallTyped(service_name, method_name, *request, *response, 
                                ser, 
                                comp, 
                                enc,
                                timeout, &error);  
    
    if (!ok && cntl) {
        cntl->SetFailed(error);   
    }

    if (done) {
        done->Run();
    }
}

} // namespace sparkpush::rpc