#ifndef RAFT_KV_FIBER_H
#define RAFT_KV_FIBER_H

#include <memory>
#include <ucontext.h>
#include <functional>

class Fiber : public std::enable_shared_from_this<Fiber> {
public:
    using ptr = std::shared_ptr<Fiber>;
    enum State { INIT, READY, RUNNING, TERM, HOLD, EXCEPT };

    Fiber();
    Fiber(std::function<void()> cb, size_t stack_size = 128 * 1024);
    ~Fiber();

    void reset(std::function<void()> cb);
    void swapIn();
    void swapOut();
    void yield();
    void resume();
    void yieldToHold();

    uint64_t getID() const { return id_; }
    State getState() const { return state_; }

    static Fiber::ptr GetThis();
    static void SetThis(Fiber *f);
    static void YieldToReady();
    static void YieldToHold();
    static uint64_t TotalFibers();
    static void MainFunc();

private:
    uint64_t id_ = 0;
    ucontext_t ctx_;
    void* stack_ = nullptr;
    size_t stack_size_ = 0;
    std::function<void()> cb_;
    State state_ = INIT;
};

#endif