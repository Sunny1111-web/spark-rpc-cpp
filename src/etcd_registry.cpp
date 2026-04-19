#include "spark_rpc/etcd_registry.h"

#ifdef SPARK_RPC_ENABLE_ETCD

#include "third_party/httplib.h"
#include "third_party/json.hpp"

#include <chrono>
#include <iostream>
#include <fstream>

using json = nlohmann::json;

namespace sparkpush::rpc {

namespace {
const std::string kEtcdPrefix = "/spark_rpc/services/";
const int kLeaseTTL = 10; // 租约失效时间 10 秒
}

// 简单的 base64 编解码实现 (Etcd v3 HTTP API 强制要求 keys/values 被 base64 编码)
std::string EtcdRegistry::Base64Encode(const std::string& in) const {
    std::string out;
    int val = 0, valb = -6;
    for (uint8_t c : in) {
        val = (val << 8) + c;
        valb += 8;
        while (valb >= 0) {
            out.push_back("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"[(val >> valb) & 0x3F]);
            valb -= 6;
        }
    }
    if (valb > -6) out.push_back("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"[((val << 8) >> (valb + 8)) & 0x3F]);
    while (out.size() % 4) out.push_back('=');
    return out;
}

std::string EtcdRegistry::Base64Decode(const std::string& in) const {
    std::string out;
    std::vector<int> T(256, -1);
    for (int i = 0; i < 64; i++) T["ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"[i]] = i;
    int val = 0, valb = -8;
    for (uint8_t c : in) {
        if (T[c] == -1) break;
        val = (val << 6) + T[c];
        valb += 6;
        if (valb >= 0) {
            out.push_back(char((val >> valb) & 0xFF));
            valb -= 8;
        }
    }
    return out;
}

EtcdRegistry::EtcdRegistry() : EtcdRegistry("etcd_config.json") {}

EtcdRegistry::EtcdRegistry(const std::string& config_file) {
    bool loaded = false;
    try {
        std::ifstream ifs(config_file);
        if (ifs.is_open()) {
            json j;
            ifs >> j;
            host_ = j.value("etcd_host", "127.0.0.1");
            port_ = j.value("etcd_port", 2379);
            loaded = true;
            std::cout << "[Etcd] Config loaded from " << config_file 
                      << ". Host: " << host_ << ", Port: " << port_ << "\n";
        }
    } catch (const std::exception& e) {
        std::cerr << "[Etcd] JSON parse error in " << config_file << ": " << e.what() << "\n";
    }

    if (!loaded) {
        std::cerr << "[Etcd] WARN: Could not optimally read " << config_file 
                  << ". Fallback to default etcd server 127.0.0.1:2379\n";
        host_ = "127.0.0.1";
        port_ = 2379;
    }
}

EtcdRegistry::EtcdRegistry(const std::string& etcd_host, int etcd_port) 
    : host_(etcd_host), port_(etcd_port) {
}

EtcdRegistry::~EtcdRegistry() {
    watch_running_ = false;
    keepalive_running_ = false;
    
    if (keepalive_thread_.joinable()) {
        keepalive_thread_.join();
    }
    
    std::lock_guard<std::mutex> lock(watch_mutex_);
    if (global_watcher_thread_ && global_watcher_thread_->joinable()) {
        global_watcher_thread_->join();
    }
}

std::string EtcdRegistry::MakeKey(const std::string& service, const Endpoint& endpoint) const {
    return kEtcdPrefix + service + "/" + endpoint.host + ":" + std::to_string(endpoint.port);
}

Endpoint EtcdRegistry::ParseEndpointFromKey(const std::string& service, const std::string& full_key) const {
    std::string prefix = kEtcdPrefix + service + "/";
    if (full_key.find(prefix) != 0) return {};
    
    std::string ep_str = full_key.substr(prefix.length());
    auto pos = ep_str.find(':');
    if (pos == std::string::npos) return {};
    
    Endpoint ep;
    ep.host = ep_str.substr(0, pos);
    ep.port = static_cast<uint16_t>(std::stoi(ep_str.substr(pos + 1)));
    return ep;
}

std::string EtcdRegistry::ExtractServiceFromKey(const std::string& full_key) const {
    if (full_key.find(kEtcdPrefix) != 0) return "";
    std::string rest = full_key.substr(kEtcdPrefix.length());
    auto pos = rest.find('/');
    if (pos == std::string::npos) return "";
    return rest.substr(0, pos);
}

void EtcdRegistry::KeepAliveLoop() {
    httplib::Client cli(host_, port_);
    while (keepalive_running_) {
        std::this_thread::sleep_for(std::chrono::seconds(kLeaseTTL / 3));
        if (!keepalive_running_ || lease_id_ == 0) break;
        
        json req_json = {
            {"ID", lease_id_.load()}
        };
        auto res = cli.Post("/v3/lease/keepalive", req_json.dump(), "application/json");
        if (!res || res->status != 200) {
            std::cerr << "[EtcdRegistry] lease keepalive failed.\n";
        }
    }
}

void EtcdRegistry::Register(const std::string& service, const Endpoint& endpoint) {
    httplib::Client cli(host_, port_);
    
    // 1. 申请跨服务复用的全局 Lease（如果还没申请过）
    int64_t current_lease = lease_id_.load();
    if (current_lease == 0) {
        json lease_req = { {"TTL", kLeaseTTL} };
        auto lease_res = cli.Post("/v3/lease/grant", lease_req.dump(), "application/json");
        if (!lease_res || lease_res->status != 200) {
            std::cerr << "[EtcdRegistry] lease grant failed.\n";
            return;
        }
        auto lease_data = json::parse(lease_res->body);
        current_lease = std::stoll(lease_data["ID"].get<std::string>());
        lease_id_.store(current_lease);
    }
    
    // 2. Put k-v (附加 lease)
    std::string key = MakeKey(service, endpoint);
    std::string val = "{\"weight\":100}";
    
    json put_req = {
        {"key", Base64Encode(key)},
        {"value", Base64Encode(val)},
        {"lease", current_lease}
    };
    
    auto put_res = cli.Post("/v3/kv/put", put_req.dump(), "application/json");
    if (!put_res || put_res->status != 200) {
        std::cerr << "[EtcdRegistry] put kv failed.\n";
        return;
    }

    // 3. 开启心跳
    if (!keepalive_running_) {
        keepalive_running_ = true;
        keepalive_thread_ = std::thread(&EtcdRegistry::KeepAliveLoop, this);
    }
}

void EtcdRegistry::Unregister(const std::string& service, const Endpoint& endpoint) {
    // 注意：如果是同一个 RpcServer 下拉起了多个服务，这里的 Lease 是被大家复用的。
    // 因此在下线单个服务时，我们绝对不能去 Revoke 这个 Lease (否则会把其他服务一起干掉)，
    // 我们只需要将其对应的 Key 原地删掉即可。Lease 会在整个程序退出或者崩溃时自动死亡。
    
    httplib::Client cli(host_, port_);
    std::string key = MakeKey(service, endpoint);
    json rm_req = { {"key", Base64Encode(key)} };
    cli.Post("/v3/kv/deleterange", rm_req.dump(), "application/json");
}

void EtcdRegistry::WatchLoop() const {
    httplib::Client cli(host_, port_);
    cli.set_read_timeout(0, 0); // 永不超时，长轮询
    
    // 直接监听整个根目录前缀
    std::string watch_key_prefix = kEtcdPrefix;
    std::string prefix_end = watch_key_prefix;
    prefix_end.back() = prefix_end.back() + 1;
    
    json watch_req = {
        {"create_request", {
            {"key", Base64Encode(watch_key_prefix)},
            {"range_end", Base64Encode(prefix_end)}
        }}
    };

    while (watch_running_) {
        // HTTP 长轮询 /v3/watch 会挂起直到有变更返回 (或者断开)
        auto res = cli.Post("/v3/watch", watch_req.dump(), "application/json");
        if (!watch_running_) break;
        
        if (res && res->status == 200) {
            // 解析事件列表并更新 cache
            try {
                auto data = json::parse(res->body);
                if (data.contains("result") && data["result"].contains("events")) {
                    std::lock_guard<std::mutex> lock(cache_mutex_);
                    
                    for (const auto& ev : data["result"]["events"]) {
                        std::string encoded_key = ev["kv"]["key"];
                        std::string decoded_key = Base64Decode(encoded_key);
                        
                        // 动态提取目标 Service
                        std::string target_service = ExtractServiceFromKey(decoded_key);
                        if (target_service.empty()) continue;
                        
                        Endpoint ep = ParseEndpointFromKey(target_service, decoded_key);
                        if (ep.host.empty()) continue;
                        
                        // 获取或初始化该 Service 的内存列表
                        auto& eps = cache_[target_service];
                        
                        std::string type = ev.value("type", "PUT");
                        if (type == "PUT") {
                            auto it = std::find_if(eps.begin(), eps.end(), [&](const Endpoint& e) {
                                return e.host == ep.host && e.port == ep.port;
                            });
                            if (it == eps.end()) {
                                eps.push_back(ep);
                            }
                        } else if (type == "DELETE") {
                            eps.erase(std::remove_if(eps.begin(), eps.end(), [&](const Endpoint& e) {
                                return e.host == ep.host && e.port == ep.port;
                            }), eps.end());
                        }
                    }
                }
            } catch (const std::exception& e) {
                std::cerr << "[EtcdRegistry] Watch events parsing failed: " << e.what() << "\n";
            }
        } else {
            // 如果出错或者断连，稍做退避重试
            std::this_thread::sleep_for(std::chrono::seconds(2));
        }
    }
}

std::vector<Endpoint> EtcdRegistry::List(const std::string& service) const {
    std::lock_guard<std::mutex> lock(cache_mutex_);
    
    // 如果已经命中缓存，并且启动了 Watcher，直接返回，实现 0 网络耗时
    if (cache_.find(service) != cache_.end()) {
        return cache_[service];
    }
    
    // 首次冷启动：全量获取节点列表
    httplib::Client cli(host_, port_);
    std::string watch_key_prefix = kEtcdPrefix + service + "/";
    std::string prefix_end = watch_key_prefix;
    prefix_end.back() = prefix_end.back() + 1;
    
    json range_req = {
        {"key", Base64Encode(watch_key_prefix)},
        {"range_end", Base64Encode(prefix_end)}
    };
    
    auto res = cli.Post("/v3/kv/range", range_req.dump(), "application/json");
    std::vector<Endpoint> endpoints;
    if (res && res->status == 200) {
        try {
            auto data = json::parse(res->body);
            if (data.contains("kvs")) {
                for (const auto& kv : data["kvs"]) {
                    std::string dec_key = Base64Decode(kv["key"]);
                    Endpoint ep = ParseEndpointFromKey(service, dec_key);
                    if (!ep.host.empty()) {
                        endpoints.push_back(ep);
                    }
                }
            }
        } catch (...) {}
    }
    cache_[service] = endpoints;
    
    // 安排后台 Watcher 根据差异进行热更新 (仅需启动一次全局监听)
    {
        std::lock_guard<std::mutex> wlock(watch_mutex_);
        if (!global_watch_started_) {
            global_watch_started_ = true;
            global_watcher_thread_ = std::make_unique<std::thread>(&EtcdRegistry::WatchLoop, this);
        }
    }
    
    return cache_[service];
}

}  // namespace sparkpush::rpc

#endif
