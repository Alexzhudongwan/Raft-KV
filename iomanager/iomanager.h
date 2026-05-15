// iomanager.h
#ifndef RAFT_KV_IOMANAGER_H
#define RAFT_KV_IOMANAGER_H

#include "scheduler.h"
#include <unordered_map>
#include <mutex>
#include <sys/epoll.h>

class IOManager : public Scheduler {
public:
    using Lock = std::lock_guard<std::mutex>;
    using ptr = std::shared_ptr<IOManager>;
    using MutexType = std::mutex;

    enum Event {
        NONE = 0x0,
        READ = EPOLLIN | EPOLLPRI,
        WRITE = EPOLLOUT,
    };

    struct FdContext {
        using MutexType = std::mutex;
        using Lock = std::lock_guard<MutexType>;

        struct EventContext {
            Scheduler* scheduler = nullptr;
            Fiber::ptr fiber;
            std::function<void()> cb;
        };

        EventContext read;
        EventContext write;
        int fd = 0;
        Event events = NONE;
        MutexType mutex;
    };

    IOManager(size_t threads = 1, bool use_caller = true, const std::string& name = "IOManager");
    ~IOManager();

    int addEvent(int fd, Event event, std::function<void()> cb = nullptr);
    bool delEvent(int fd, Event event);
    bool cancelEvent(int fd, Event event);
    bool cancelAll(int fd);

    static IOManager* GetThis();

protected:
    void tickle() override;
    void idle() override;
    bool stopping() override;
    bool stopping(uint64_t& timeout);
    void onIdle();

private:
    void contextResize(size_t size);
    void onTimerInsertedAtFront();
    void triggerEvent(FdContext* fd_ctx, Event event);

    int epfd_ = -1;
    int tickle_fds_[2];
    std::atomic<size_t> pending_event_count_{0};
    std::vector<FdContext*> fd_contexts_;
    MutexType io_mutex_;
};

#endif