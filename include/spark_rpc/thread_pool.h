#pragma once

#include <condition_variable>
#include <cstddef>
#include <functional>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <vector>

namespace sparkpush {

// 轻量线程池，用于 RPC 处理回调，无第三方依赖。
class ThreadPool {
public:
    // 创建线程池，thread_num=0 时按硬件并发数创建，name 仅用于日志
    explicit ThreadPool(size_t thread_num = 0, const std::string& name = "");
    ~ThreadPool();

    // 启动所有工作线程，重复调用会被忽略
    void Start();
    // 停止线程池，等待线程退出并清空遗留任务
    void Stop();

    // 提交一个可调用任务，失败时（已停止或空任务）直接返回
    void Submit(std::function<void()> task);

    // 当前工作线程数
    size_t size() const { return thread_num_; }

private:
    // 工作线程循环，不断提取队列任务并执行
    void WorkerLoop(size_t worker_id);

    size_t thread_num_;                             // 目标工作线程数量
    std::string name_;                              // 线程池名称，便于日志标识
    std::vector<std::thread> workers_;              // 线程对象列表
    std::queue<std::function<void()>> tasks_;       // 待执行任务队列
    std::mutex mutex_;                              // 保护任务队列与状态的互斥锁
    std::condition_variable cv_;                    // 用于线程阻塞/唤醒的条件变量
    bool stopping_{false};                          // 停止标记，通知线程退出
};

}  // namespace sparkpush


