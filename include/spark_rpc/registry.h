#pragma once

#include <cstdint>
#include <string>
#include <mutex>
#include <unordered_map>
#include <vector>

namespace sparkpush::rpc {

struct Endpoint {
    std::string host;   // 主机名或 IP
    uint16_t port{0};   // 端口
};

// 抽象服务注册中心接口
class Registry {
public:
    virtual ~Registry() = default;
    
    // 注册服务节点
    virtual void Register(const std::string& service, const Endpoint& endpoint) = 0;
    // 取消注册指定节点
    virtual void Unregister(const std::string& service, const Endpoint& endpoint) = 0;
    // 列出某个服务的所有节点
    virtual std::vector<Endpoint> List(const std::string& service) const = 0;
};

// 兼容老版本的纯本地内存注册中心实现
class LocalRegistry : public Registry {
public:
    void Register(const std::string& service, const Endpoint& endpoint) override;
    void Unregister(const std::string& service, const Endpoint& endpoint) override;
    std::vector<Endpoint> List(const std::string& service) const override;

private:
    mutable std::mutex mutex_;                                         // 保护 services_ 的锁
    std::unordered_map<std::string, std::vector<Endpoint>> services_;  // 服务 -> 节点列表
};

}  // namespace sparkpush::rpc

