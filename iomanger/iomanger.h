#ifndef RAFT_KV_IOMANAGER_H
#define RAFT_KV_IOMANAGER_H

#include "scheduler.h"
#include "epoller.h"
#include "channel.h"
#include <unordered_map>
#include <mutex>

class IOManager : public Scheduler {
public:
    enum Event { NONE = 0, READ = EPOLLIN | EPOLLPRI, WRITE = EPOLLOUT };

    IOManager(size_t threads = 1, bool use_caller = true, const std::string& name = "IOManager");
    ~IOManager();

    int addEvent(int fd, Event event, std::function<void()> cb);
    bool delEvent(int fd, Event event);
    bool cancelEvent(int fd, Event event);
    bool cancelAll(int fd);

    static IOManager* GetThis();

protected:
    void tickle() override;
    void idle() override;
    bool stopping() override;

private:
    struct FdContext {
        struct EventCtx {
            Scheduler* scheduler = nullptr;
            std::function<void()> cb;
        };
        EventCtx readCtx;
        EventCtx writeCtx;
        int fd = -1;
        Event events = NONE;
        std::mutex mutex;
    };

    void contextResize(size_t size);

    int epfd_;
    int tickleFds_[2];
    std::atomic<size_t> pendingEventCount_{0};
    std::vector<FdContext*> fdContexts_;
    std::mutex mutex_;
};

#endif