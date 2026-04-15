#include "spark_rpc/registry.h"

#include <algorithm>
#include <mutex>

namespace sparkpush::rpc {

namespace {

// 判断两个节点是否等价
bool Equals(const Endpoint& lhs, const Endpoint& rhs) {
    return lhs.host == rhs.host && lhs.port == rhs.port;
}

}  // namespace

// 注册服务节点，避免重复
void ServiceRegistry::Register(const std::string& service, const Endpoint& endpoint) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto& vec = services_[service];
    auto it = std::find_if(vec.begin(), vec.end(), [&](const Endpoint& ep) { return Equals(ep, endpoint); });
    if (it == vec.end()) {
        vec.push_back(endpoint);
    }
}

// 取消注册指定节点
void ServiceRegistry::Unregister(const std::string& service, const Endpoint& endpoint) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = services_.find(service);
    if (it == services_.end()) {
        return;
    }
    auto& vec = it->second;
    vec.erase(std::remove_if(vec.begin(), vec.end(), [&](const Endpoint& ep) { return Equals(ep, endpoint); }), vec.end());
}

// 列出服务的所有节点（线程安全复制）
std::vector<Endpoint> ServiceRegistry::List(const std::string& service) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = services_.find(service);
    if (it == services_.end()) {
        return {};
    }
    return it->second;
}

}  // namespace sparkpush::rpc

