#include "fiber.h"
#include <atomic>
#include <cassert>
#include <cstdlib>
#include <iostream>
#include <vector>

namespace {
    static std::atomic<uint64_t> s_fiber_id{0};
    static std::atomic<uint64_t> s_fiber_count{0};
    static thread_local Fiber* t_fiber = nullptr;
    static thread_local Fiber::ptr t_main_fiber = nullptr;
    static thread_local std::vector<Fiber::ptr> t_fibers;
}

Fiber::Fiber() {
    id_ = ++s_fiber_id;
    ++s_fiber_count;
    state_ = RUNNING;

    if (getcontext(&ctx_) != 0) {
        std::cerr << "Fiber: getcontext failed" << std::endl;
        exit(1);
    }

    t_fiber = this;
}

Fiber::Fiber(std::function<void()> cb, size_t stack_size)
    : id_(++s_fiber_id), cb_(std::move(cb)), stack_size_(stack_size ? stack_size : 128 * 1024) {
    ++s_fiber_count;

    if (posix_memalign(&stack_, 16, stack_size_) != 0) {
        std::cerr << "Fiber: posix_memalign failed" << std::endl;
        exit(1);
    }

    if (getcontext(&ctx_) != 0) {
        std::cerr << "Fiber: getcontext failed" << std::endl;
        free(stack_);
        exit(1);
    }

    ctx_.uc_stack.ss_sp = stack_;
    ctx_.uc_stack.ss_size = stack_size_;
    ctx_.uc_link = nullptr;

    makecontext(&ctx_, &Fiber::MainFunc, 0);
    state_ = READY;
}

Fiber::~Fiber() {
    --s_fiber_count;
    if (stack_) {
        free(stack_);
        stack_ = nullptr;
    }
}

void Fiber::reset(std::function<void()> cb) {
    if (state_ == RUNNING || state_ == TERM) {
        return;
    }

    cb_ = std::move(cb);

    if (getcontext(&ctx_) != 0) {
        std::cerr << "Fiber: getcontext failed in reset" << std::endl;
        return;
    }

    ctx_.uc_stack.ss_sp = stack_;
    ctx_.uc_stack.ss_size = stack_size_;
    ctx_.uc_link = nullptr;

    makecontext(&ctx_, &Fiber::MainFunc, 0);
    state_ = READY;
}

void Fiber::swapIn() {
    SetThis(this);
    assert(state_ != RUNNING);
    state_ = RUNNING;

    if (swapcontext(&t_main_fiber->ctx_, &ctx_) != 0) {
        std::cerr << "swapcontext failed in swapIn" << std::endl;
        exit(1);
    }
}

void Fiber::swapOut() {
    SetThis(t_main_fiber.get());

    if (swapcontext(&ctx_, &t_main_fiber->ctx_) != 0) {
        std::cerr << "swapcontext failed in swapOut" << std::endl;
        exit(1);
    }
}

void Fiber::yield() {
    Fiber::ptr cur = GetThis();
    cur->state_ = READY;
    cur->swapOut();
}

void Fiber::resume() {
    assert(state_ == READY || state_ == HOLD);
    swapIn();
}

void Fiber::yieldToHold() {
    Fiber::ptr cur = GetThis();
    cur->state_ = HOLD;
    cur->swapOut();
}

Fiber::ptr Fiber::GetThis() {
    if (t_fiber) {
        return t_fiber->shared_from_this();
    }

    Fiber::ptr main_fiber(new Fiber);
    assert(t_fiber == main_fiber.get());
    t_main_fiber = main_fiber;
    return main_fiber;
}

void Fiber::SetThis(Fiber* f) {
    t_fiber = f;
}

void Fiber::YieldToReady() {
    Fiber::ptr cur = GetThis();
    cur->state_ = READY;
    cur->swapOut();
}

void Fiber::YieldToHold() {
    Fiber::ptr cur = GetThis();
    cur->state_ = HOLD;
    cur->swapOut();
}

uint64_t Fiber::TotalFibers() {
    return s_fiber_count;
}

void Fiber::MainFunc() {
    Fiber::ptr cur = GetThis();
    try {
        cur->cb_();
        cur->cb_ = nullptr;
        cur->state_ = TERM;
    } catch (std::exception& ex) {
        cur->state_ = EXCEPT;
        std::cerr << "Fiber Exception: " << ex.what() << std::endl;
    }

    auto raw_ptr = cur.get();
    cur.reset();
    raw_ptr->swapOut();
}