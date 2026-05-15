// iomanager.cpp
#include "iomanager.h"
#include <unistd.h>
#include <fcntl.h>
#include <cstring>
#include <cassert>
#include <iostream>
#include <sys/epoll.h>
#include <mutex>
#include <errno.h>

static thread_local IOManager* t_iomanager = nullptr;

IOManager* IOManager::GetThis() {
    return t_iomanager;
}

IOManager::IOManager(size_t threads, bool use_caller, const std::string& name)
    : Scheduler(name, threads, use_caller) {
    // 设置线程本地变量
    if (!t_iomanager) {
        t_iomanager = this;
    }

    epfd_ = epoll_create1(EPOLL_CLOEXEC);
    assert(epfd_ > 0);

    int ret = pipe(tickle_fds_);
    assert(ret == 0);

    epoll_event event;
    memset(&event, 0, sizeof(event));
    event.events = EPOLLIN | EPOLLET;
    event.data.fd = tickle_fds_[0];

    ret = fcntl(tickle_fds_[0], F_SETFL, O_NONBLOCK);
    assert(ret == 0);

    ret = epoll_ctl(epfd_, EPOLL_CTL_ADD, tickle_fds_[0], &event);
    assert(ret == 0);

    contextResize(64);
    start();
}

IOManager::~IOManager() {
    stop();
    close(epfd_);
    close(tickle_fds_[0]);
    close(tickle_fds_[1]);

    for (auto ctx : fd_contexts_) {
        if (ctx) {
            delete ctx;
        }
    }
}

void IOManager::contextResize(size_t size) {
    fd_contexts_.resize(size);
    for (size_t i = 0; i < fd_contexts_.size(); ++i) {
        if (!fd_contexts_[i]) {
            fd_contexts_[i] = new FdContext;
            fd_contexts_[i]->fd = i;
        }
    }
}

int IOManager::addEvent(int fd, Event event, std::function<void()> cb) {
    std::cout << "addEvent called for fd " << fd << std::endl;

    FdContext* fd_ctx = nullptr;
    {
        Lock lock(io_mutex_);
        std::cout << "Current fd_contexts size: " << fd_contexts_.size() << std::endl;
        if ((size_t)fd >= fd_contexts_.size()) {
            std::cout << "Resizing to " << fd * 1.5 << std::endl;
            contextResize(fd * 1.5);
        }
        fd_ctx = fd_contexts_[fd];
    }

    FdContext::Lock lock2(fd_ctx->mutex);
    std::cout << "Current events for fd " << fd << ": " << fd_ctx->events << std::endl;
    if (fd_ctx->events & event) {
        std::cout << "Event already exists" << std::endl;
        return -1;
    }

    int op = fd_ctx->events ? EPOLL_CTL_MOD : EPOLL_CTL_ADD;
    std::cout << "epoll op: " << (op == EPOLL_CTL_ADD ? "ADD" : "MOD") << std::endl;

    epoll_event epevent;
    epevent.events = EPOLLET | static_cast<uint32_t>(fd_ctx->events) | static_cast<uint32_t>(event);
    epevent.data.ptr = fd_ctx;

    int ret = epoll_ctl(epfd_, op, fd, &epevent);
    if (ret) {
        std::cout << "epoll_ctl failed: " << strerror(errno) << std::endl;
        return -1;
    }

    std::cout << "epoll_ctl succeeded" << std::endl;

    ++pending_event_count_;
    fd_ctx->events = static_cast<Event>(fd_ctx->events | event);
    std::cout << "New events for fd " << fd << ": " << fd_ctx->events << std::endl;

    FdContext::EventContext& event_ctx = (event == READ) ? fd_ctx->read : fd_ctx->write;
    event_ctx.scheduler = Scheduler::GetThis();
    if (!event_ctx.scheduler) {
        event_ctx.scheduler = this;
    }
    std::cout << "Scheduler: " << event_ctx.scheduler << std::endl;

    if (cb) {
        event_ctx.cb = std::move(cb);
        std::cout << "Callback set" << std::endl;
    } else {
        event_ctx.fiber = Fiber::GetThis();
        std::cout << "Fiber set" << std::endl;
    }

    return 0;
}

bool IOManager::delEvent(int fd, Event event) {
    FdContext* fd_ctx = nullptr;
    {
        Lock lock(io_mutex_);
        if ((size_t)fd >= fd_contexts_.size()) {
            return false;
        }
        fd_ctx = fd_contexts_[fd];
    }

    FdContext::Lock lock2(fd_ctx->mutex);
    if (!(fd_ctx->events & event)) {
        return false;
    }

    Event new_events = static_cast<Event>(fd_ctx->events & ~event);
    int op = new_events ? EPOLL_CTL_MOD : EPOLL_CTL_DEL;
    epoll_event epevent;
    epevent.events = EPOLLET | static_cast<uint32_t>(new_events);
    epevent.data.ptr = fd_ctx;

    if (epoll_ctl(epfd_, op, fd, &epevent)) {
        return false;
    }

    --pending_event_count_;
    fd_ctx->events = new_events;

    FdContext::EventContext& event_ctx = (event == READ) ? fd_ctx->read : fd_ctx->write;
    event_ctx.scheduler = nullptr;
    event_ctx.cb = nullptr;
    event_ctx.fiber = nullptr;

    return true;
}

bool IOManager::cancelEvent(int fd, Event event) {
    FdContext* fd_ctx = nullptr;
    {
        Lock lock(io_mutex_);
        if ((size_t)fd >= fd_contexts_.size()) {
            return false;
        }
        fd_ctx = fd_contexts_[fd];
    }

    FdContext::Lock lock2(fd_ctx->mutex);
    if (!(fd_ctx->events & event)) {
        return false;
    }

    Event new_events = static_cast<Event>(fd_ctx->events & ~event);
    int op = new_events ? EPOLL_CTL_MOD : EPOLL_CTL_DEL;
    epoll_event epevent;
    epevent.events = EPOLLET | static_cast<uint32_t>(new_events);
    epevent.data.ptr = fd_ctx;

    if (epoll_ctl(epfd_, op, fd, &epevent)) {
        return false;
    }

    triggerEvent(fd_ctx, event);
    --pending_event_count_;

    return true;
}

bool IOManager::cancelAll(int fd) {
    FdContext* fd_ctx = nullptr;
    {
        Lock lock(io_mutex_);
        if ((size_t)fd >= fd_contexts_.size()) {
            return false;
        }
        fd_ctx = fd_contexts_[fd];
    }

    FdContext::Lock lock2(fd_ctx->mutex);
    if (!fd_ctx->events) {
        return false;
    }

    int op = EPOLL_CTL_DEL;
    epoll_event epevent;
    epevent.events = EPOLLET;
    epevent.data.ptr = fd_ctx;

    if (epoll_ctl(epfd_, op, fd, &epevent)) {
        return false;
    }

    if (fd_ctx->events & READ) {
        triggerEvent(fd_ctx, READ);
        --pending_event_count_;
    }

    if (fd_ctx->events & WRITE) {
        triggerEvent(fd_ctx, WRITE);
        --pending_event_count_;
    }

    fd_ctx->events = NONE;
    return true;
}

void IOManager::triggerEvent(FdContext* fd_ctx, Event event) {
    std::cout << "triggerEvent called for fd " << fd_ctx->fd << ", event: " << event << std::endl;

    FdContext::EventContext& event_ctx = (event == READ) ? fd_ctx->read : fd_ctx->write;
    Scheduler* sched = event_ctx.scheduler ? event_ctx.scheduler : this;

    if (event_ctx.cb) {
        std::cout << "Scheduling callback" << std::endl;
        sched->schedule(event_ctx.cb);
    } else if (event_ctx.fiber) {
        std::cout << "Scheduling fiber" << std::endl;
        sched->schedule(event_ctx.fiber);
    }

    // 对于边缘触发，我们需要清空事件上下文
    event_ctx.scheduler = nullptr;
    event_ctx.cb = nullptr;
    event_ctx.fiber = nullptr;
}

void IOManager::tickle() {
    int ret = write(tickle_fds_[1], "T", 1);
    if (ret < 0 && errno == EAGAIN) {
        // pipe is full, that's fine — a previous tickle is still pending
        return;
    }
    assert(ret == 1);
}

bool IOManager::stopping() {
    uint64_t timeout = 0;
    return stopping(timeout);
}

bool IOManager::stopping(uint64_t& timeout) {
    return pending_event_count_ == 0 && Scheduler::stopping();
}

void IOManager::idle() {
    std::cout << "idle thread started" << std::endl;
    const int MAX_EVENTS = 256;
    epoll_event events[MAX_EVENTS];

    while (true) {
        // Check if we should stop: no tasks left and shutdown requested.
        // We do NOT require pending_event_count_ == 0 here, because during
        // shutdown pending IO events can be safely discarded.
        {
            std::unique_lock<MutexType> lock(mutex_);
            if (stopping_ && tasks_.empty() && busy_thread_number_ == 0) {
                break;
            }
        }

        // 1. Process tasks from the scheduler's task queue
        Task task;
        bool has_task = false;
        {
            std::unique_lock<MutexType> lock(mutex_);
            auto it = tasks_.begin();
            for (; it != tasks_.end(); ++it) {
                if (it->thread_id == -1 ||
                    it->thread_id == (int)std::hash<std::thread::id>()(std::this_thread::get_id())) {
                    has_task = true;
                    break;
                }
            }
            if (has_task) {
                task = *it;
                tasks_.erase(it);
                ++busy_thread_number_;
            }
        }

        if (has_task) {
            if (task.fiber) {
                task.fiber->resume();
            } else if (task.f) {
                Fiber::ptr cb_fiber(new Fiber(task.f, 0));
                cb_fiber->resume();
            }
            --busy_thread_number_;
            continue;
        }

        // 2. No tasks - wait for IO events
        int ret = epoll_wait(epfd_, events, MAX_EVENTS, 1000);

        if (ret < 0 && errno == EINTR) {
            continue;
        }

        std::cout << "epoll_wait returned " << ret << " events" << std::endl;

        for (int i = 0; i < ret; ++i) {
            if (events[i].data.fd == tickle_fds_[0]) {
                std::cout << "tickle event received" << std::endl;
                char dummy[256];
                while (read(tickle_fds_[0], dummy, sizeof(dummy)) > 0);
                continue;
            }

            FdContext* fd_ctx = static_cast<FdContext*>(events[i].data.ptr);
            if (!fd_ctx) {
                continue;
            }

            FdContext::Lock lock(fd_ctx->mutex);

            int real_events = NONE;
            if (events[i].events & (EPOLLIN | EPOLLPRI)) {
                real_events |= READ;
            }
            if (events[i].events & EPOLLOUT) {
                real_events |= WRITE;
            }
            if (events[i].events & (EPOLLERR | EPOLLHUP)) {
                real_events |= (READ | WRITE);
            }

            int left_events = fd_ctx->events & ~real_events;
            int op = left_events ? EPOLL_CTL_MOD : EPOLL_CTL_DEL;
            epoll_event epevent;
            epevent.events = EPOLLET | static_cast<uint32_t>(left_events);
            epevent.data.ptr = fd_ctx;

            if (epoll_ctl(epfd_, op, fd_ctx->fd, &epevent)) {
                continue;
            }

            if (real_events & READ) {
                triggerEvent(fd_ctx, READ);
                --pending_event_count_;
            }
            if (real_events & WRITE) {
                triggerEvent(fd_ctx, WRITE);
                --pending_event_count_;
            }
        }
    }
    std::cout << "idle thread exiting" << std::endl;
}