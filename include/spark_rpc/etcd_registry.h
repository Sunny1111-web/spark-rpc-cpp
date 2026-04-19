#pragma once

#include "spark_rpc/registry.h"

#include <atomic>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace sparkpush::rpc {

// 基于 Etcd v3 REST API (gRPC-Gateway) 的 HTTP 注册中心
class EtcdRegistry : public Registry {
public:
    // 从配置文件加载，默认文件名为 etcd_config.json
    EtcdRegistry();
    EtcdRegistry(const std::string& config_file);
    // etcd_host 必须形如 "127.0.0.1", port 如 2379
    EtcdRegistry(const std::string& etcd_host, int etcd_port);
    ~EtcdRegistry() override;

    // --- 服务端接口 ---
    // 向 Etcd 申请租约并注册临时节点，自动开启后台续租线程
    void Register(const std::string& service, const Endpoint& endpoint) override;
    
    // 主动放弃租约、删除节点并停止续租
    void Unregister(const std::string& service, const Endpoint& endpoint) override;

    // --- 客户端接口 ---
    // 返回存活节点，内部具有 cache 和 watch 长轮询极速机制
    std::vector<Endpoint> List(const std::string& service) const override;

private:
    std::string MakeKey(const std::string& service, const Endpoint& endpoint) const;
    Endpoint ParseEndpointFromKey(const std::string& service, const std::string& full_key) const;
    
    // Base64 编码解码辅助函数 (Etcd 的 value 和 key 在 HTTP API 中需 base64)
    std::string Base64Encode(const std::string& in) const;
    std::string Base64Decode(const std::string& in) const;

    std::string host_;
    int port_;
    
    // Server 端租约状态
    std::atomic<int64_t> lease_id_{0};
    std::atomic<bool> keepalive_running_{false};
    std::thread keepalive_thread_;
    void KeepAliveLoop();

    // Client 端本地缓存
    mutable std::mutex cache_mutex_;
    mutable std::unordered_map<std::string, std::vector<Endpoint>> cache_;
    
    // Client 端长轮询全局 Watcher 状态
    mutable std::mutex watch_mutex_;
    mutable bool global_watch_started_{false};
    mutable std::unique_ptr<std::thread> global_watcher_thread_;
    mutable std::atomic<bool> watch_running_{true};
    void WatchLoop() const;
    std::string ExtractServiceFromKey(const std::string& full_key) const;
};

}  // namespace sparkpush::rpc
