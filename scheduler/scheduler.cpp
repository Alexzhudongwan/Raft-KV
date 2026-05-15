#include "scheduler.h"
#include <cassert>
#include <functional>
#include <thread>
#include <iostream>

static thread_local Scheduler* t_scheduler = nullptr;
static thread_local Fiber* t_scheduler_fiber = nullptr;

Scheduler* Scheduler::GetThis() {
    return t_scheduler;
}

Fiber* Scheduler::GetMainFiber() {
    return t_scheduler_fiber;
}

Scheduler::Scheduler(const std::string& name, size_t thread_number, bool use_caller)
    : name_(name), use_caller_(use_caller), thread_number_(thread_number) {
    assert(thread_number > 0);

    if (use_caller_) {
        Fiber::GetThis();
        --thread_number_;
        root_fiber_.reset(new Fiber(std::bind(&Scheduler::run, this), 0));
        t_scheduler = this;
        t_scheduler_fiber = root_fiber_.get();
        root_thread_id_ = std::hash<std::thread::id>()(std::this_thread::get_id());
        thread_ids_.push_back(root_thread_id_);
    } else {
        root_thread_id_ = -1;
    }
}

Scheduler::~Scheduler() {
    if (GetThis() == this) {
        t_scheduler = nullptr;
    }
}

void Scheduler::start() {
    std::lock_guard<MutexType> lock(mutex_);
    if (!stopping_) {
        return;
    }

    stopping_ = false;
    threads_.reserve(thread_number_);
    for (size_t i = 0; i < thread_number_; ++i) {
        threads_.emplace_back(std::bind(&Scheduler::run, this));
        thread_ids_.push_back(std::hash<std::thread::id>()(threads_[i].get_id()));
    }
}

void Scheduler::stop() {
    {
        std::lock_guard<MutexType> lock(mutex_);
        stopping_ = true;
    }

    cv_.notify_all();

    for (size_t i = 0; i < thread_number_; ++i) {
        tickle();
    }

    if (root_fiber_) {
        tickle();
        if (!stopping()) {
            root_fiber_->resume();
        }
    }

    for (auto& th : threads_) {
        if (th.joinable()) {
            th.join();
        }
    }
    threads_.clear();
}

void Scheduler::run() {
    t_scheduler = this;
    if (std::hash<std::thread::id>()(std::this_thread::get_id()) != root_thread_id_) {
        t_scheduler_fiber = Fiber::GetThis().get();
    }

    idle();
}

void Scheduler::tickle() {
    cv_.notify_one();
}

bool Scheduler::stopping() {
    std::lock_guard<MutexType> lock(mutex_);
    return stopping_ && tasks_.empty() && busy_thread_number_ == 0;
}

void Scheduler::idle() {
    while (!stopping()) {
        Task task;
        {
            std::unique_lock<MutexType> lock(mutex_);
            cv_.wait(lock, [this] {
                return stopping_ || !tasks_.empty();
            });

            if (stopping_ && tasks_.empty()) {
                break;
            }

            if (!tasks_.empty()) {
                task = tasks_.front();
                tasks_.pop_front();
                ++busy_thread_number_;
            } else {
                continue;
            }
        }

        if (task.fiber) {
            task.fiber->resume();
            --busy_thread_number_;
        } else if (task.f) {
            Fiber::ptr cb_fiber(new Fiber(task.f, 0));
            cb_fiber->resume();
            --busy_thread_number_;
        }
    }
}