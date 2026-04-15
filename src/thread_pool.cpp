#include "spark_rpc/thread_pool.h"

#include <cstdio>

namespace sparkpush {

namespace {
// 规范化线程数量：如果用户传入0则退化为硬件并发数，避免无线程可用
size_t NormalizeThreadNum(size_t requested) {
    if (requested > 0) {
        return requested;
    }
    const size_t hw = std::thread::hardware_concurrency();
    return hw > 0 ? hw : 1;
}
}  // namespace

ThreadPool::ThreadPool(size_t thread_num, const std::string& name)
    : thread_num_(NormalizeThreadNum(thread_num)), name_(name) {}

ThreadPool::~ThreadPool() {
    // 析构时确保线程退出，防止悬挂线程
    Stop();
}

void ThreadPool::Start() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!workers_.empty()) {
        return;
    }
    // 重新启动时重置停止标记
    stopping_ = false;
    workers_.reserve(thread_num_);
    for (size_t i = 0; i < thread_num_; ++i) {
        // 为每个工作线程绑定自身序号，便于日志定位
        workers_.emplace_back([this, i]() { WorkerLoop(i); });
    }
}

void ThreadPool::Stop() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_) return;
        stopping_ = true;
    }
    // 唤醒所有等待线程以便它们感知停止状态
    cv_.notify_all();
    for (auto& t : workers_) {
        if (t.joinable()) {
            t.join();
        }
    }
    workers_.clear();

    // 清理遗留任务，避免下次启动时执行旧任务
    std::queue<std::function<void()>> empty;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        std::swap(tasks_, empty);
    }
}

void ThreadPool::Submit(std::function<void()> task) {
    if (!task) return;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (stopping_) return;
        tasks_.push(std::move(task));
    }
    // 唤醒一个工作线程处理新任务
    cv_.notify_one();
}

void ThreadPool::WorkerLoop(size_t worker_id) {
    while (true) {
        std::function<void()> task;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            cv_.wait(lock, [this]() { return stopping_ || !tasks_.empty(); });
            if (stopping_ && tasks_.empty()) {
                return;
            }
            task = std::move(tasks_.front());
            tasks_.pop();
        }
        try {
            // 捕获任务异常，避免线程异常退出
            task();
        } catch (const std::exception& ex) {
            std::fprintf(stderr, "[thread_pool:%s] worker %zu exception: %s\n", name_.c_str(), worker_id, ex.what());
        } catch (...) {
            std::fprintf(stderr, "[thread_pool:%s] worker %zu unknown exception\n", name_.c_str(), worker_id);
        }
    }
}

}  // namespace sparkpush


