#ifndef RAFT_KV_SCHEDULER_H
#define RAFT_KV_SCHEDULER_H

#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>
#include <atomic>
#include <condition_variable>
#include "fiber.h"

class Scheduler {
public:
    using ptr = std::shared_ptr<Scheduler>;
    using MutexType = std::mutex;

    Scheduler(const std::string& name = "Scheduler", size_t thread_number = 1, bool use_caller = true);
    virtual ~Scheduler();

    const std::string& getName() const { return name_; }

    static Scheduler* GetThis();
    static Fiber* GetMainFiber();

    template <class TaskType>
    void schedule(TaskType t, int thread = -1) {
        bool need_tickle = false;
        {
            std::lock_guard<MutexType> lock(mutex_);
            need_tickle = scheduleNoLock(t, thread);
        }
        if (need_tickle) {
            tickle();
        }
    }

    void start();
    void stop();

protected:
    struct Task {
        using ptr = std::shared_ptr<Task>;
        std::function<void()> f;
        Fiber::ptr fiber;
        int thread_id;

        Task(std::function<void()> f, int thread)
            : f(std::move(f)), thread_id(thread) {}
        Task(Fiber::ptr fi, int thread)
            : fiber(fi), thread_id(thread) {}
        Task() : thread_id(-1) {}
    };

    virtual void tickle();
    virtual void idle();
    virtual bool stopping();
    void run();
    bool hasIdleThreads() const { return idle_thread_number_ > 0; }

    std::string name_;
    mutable MutexType mutex_;
    std::atomic<size_t> busy_thread_number_{0};
    std::atomic<size_t> idle_thread_number_{0};
    std::list<Task> tasks_;
    std::atomic<bool> stopping_{true};
    std::condition_variable_any cv_;

private:
    template <class TaskType>
    bool scheduleNoLock(TaskType t, int thread) {
        bool need_tickle = tasks_.empty();
        Task task(t, thread);
        if (task.fiber || task.f) {
            tasks_.push_back(task);
        }
        return need_tickle;
    }

    std::vector<std::thread> threads_;
    size_t thread_number_;
    bool use_caller_;
    Fiber::ptr root_fiber_;
    int root_thread_id_ = -1;
    std::vector<int> thread_ids_;
};

#endif