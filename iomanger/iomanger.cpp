#include "iomanager.h"
#include <unistd.h>
#include <fcntl.h>
#include <cstring>
#include <cassert>

static thread_local IOManager* t_cur_iomanager = nullptr;

IOManager* IOManager::GetThis() {
    return dynamic_cast<IOManager*>(Scheduler::GetThis());
}

IOManager::IOManager(size_t threads, bool use_caller, const std::string& name)
    : Scheduler(name, threads, use_caller) {
    epfd_ = epoll_create1(EPOLL_CLOEXEC);
    assert(epfd_ > 0);

    int ret = pipe(tickleFds_);
    assert(ret == 0);

    epoll_event event;
    memset(&event, 0, sizeof(event));
    event.events = EPOLLIN | EPOLLET;
    event.data.fd = tickleFds_[0];
    ret = fcntl(tickleFds_[0], F_SETFL, O_NONBLOCK);
    assert(ret == 0);
    ret = epoll_ctl(epfd_, EPOLL_CTL_ADD, tickleFds_[0], &event);
    assert(ret == 0);

    contextResize(32);
    start();
}

IOManager::~IOManager() {
    stop();
    close(epfd_);
    close(tickleFds_[0]);
    close(tickleFds_[1]);
    for (auto ctx : fdContexts_) if (ctx) delete ctx;
}

void IOManager::contextResize(size_t size) {
    fdContexts_.resize(size);
    for (size_t i = 0; i < fdContexts_.size(); ++i) {
        if (!fdContexts_[i]) {
            fdContexts_[i] = new FdContext;
            fdContexts_[i]->fd = i;
        }
    }
}

int IOManager::addEvent(int fd, Event event, std::function<void()> cb) {
    if ((size_t)fd >= fdContexts_.size()) {
        std::lock_guard<std::mutex> lock(mutex_);
        contextResize(fd * 1.5);
    }
    FdContext* ctx = fdContexts_[fd];
    std::lock_guard<std::mutex> lock(ctx->mutex);

    int op = ctx->events ? EPOLL_CTL_MOD : EPOLL_CTL_ADD;
    epoll_event epevent;
    epevent.events = EPOLLET | ctx->events | event;
    epevent.data.ptr = ctx;

    int ret = epoll_ctl(epfd_, op, fd, &epevent);
    if (ret) return -1;

    ++pendingEventCount_;
    ctx->events = (Event)(ctx->events | event);
    FdContext::EventCtx& eventCtx = (event == READ) ? ctx->readCtx : ctx->writeCtx;
    eventCtx.scheduler = Scheduler::GetThis();
    eventCtx.cb = std::move(cb);
    return 0;
}

bool IOManager::delEvent(int fd, Event event) {
    if ((size_t)fd >= fdContexts_.size()) return false;
    FdContext* ctx = fdContexts_[fd];
    std::lock_guard<std::mutex> lock(ctx->mutex);
    if (!(ctx->events & event)) return false;
    Event newEvents = (Event)(ctx->events & ~event);
    int op = newEvents ? EPOLL_CTL_MOD : EPOLL_CTL_DEL;
    epoll_event epevent;
    epevent.events = EPOLLET | newEvents;
    epevent.data.ptr = ctx;
    if (epoll_ctl(epfd_, op, fd, &epevent)) return false;
    --pendingEventCount_;
    ctx->events = newEvents;
    return true;
}

bool IOManager::cancelEvent(int fd, Event event) {
    if ((size_t)fd >= fdContexts_.size()) return false;
    FdContext* ctx = fdContexts_[fd];
    std::lock_guard<std::mutex> lock(ctx->mutex);
    if (!(ctx->events & event)) return false;
    Event newEvents = (Event)(ctx->events & ~event);
    int op = newEvents ? EPOLL_CTL_MOD : EPOLL_CTL_DEL;
    epoll_event epevent;
    epevent.events = EPOLLET | newEvents;
    epevent.data.ptr = ctx;
    if (epoll_ctl(epfd_, op, fd, &epevent)) return false;
    FdContext::EventCtx& eventCtx = (event == READ) ? ctx->readCtx : ctx->writeCtx;
    if (eventCtx.cb) eventCtx.scheduler->scheduler(eventCtx.cb);
    eventCtx.cb = nullptr;
    --pendingEventCount_;
    return true;
}

bool IOManager::cancelAll(int fd) {
    if ((size_t)fd >= fdContexts_.size()) return false;
    FdContext* ctx = fdContexts_[fd];
    std::lock_guard<std::mutex> lock(ctx->mutex);
    if (!ctx->events) return false;
    if (epoll_ctl(epfd_, EPOLL_CTL_DEL, fd, nullptr)) return false;
    if (ctx->events & READ && ctx->readCtx.cb) {
        ctx->readCtx.scheduler->scheduler(ctx->readCtx.cb);
        --pendingEventCount_;
    }
    if (ctx->events & WRITE && ctx->writeCtx.cb) {
        ctx->writeCtx.scheduler->scheduler(ctx->writeCtx.cb);
        --pendingEventCount_;
    }
    ctx->events = NONE;
    ctx->readCtx.cb = nullptr;
    ctx->writeCtx.cb = nullptr;
    return true;
}

void IOManager::tickle() {
    if (!hasIdleThreads()) return;
    write(tickleFds_[1], "T", 1);
}

void IOManager::idle() {
    const int MAX_EVENTS = 256;
    epoll_event events[MAX_EVENTS];
    while (true) {
        if (stopping()) break;
        int ret = epoll_wait(epfd_, events, MAX_EVENTS, 1000);
        for (int i = 0; i < ret; ++i) {
            if (events[i].data.fd == tickleFds_[0]) {
                char dummy[256];
                while (read(tickleFds_[0], dummy, sizeof(dummy)) > 0);
                continue;
            }
            FdContext* ctx = static_cast<FdContext*>(events[i].data.ptr);
            std::lock_guard<std::mutex> lock(ctx->mutex);
            int realEvents = NONE;
            if (events[i].events & (EPOLLIN | EPOLLPRI)) realEvents |= READ;
            if (events[i].events & EPOLLOUT) realEvents |= WRITE;
            int leftEvents = ctx->events & ~realEvents;
            int op = leftEvents ? EPOLL_CTL_MOD : EPOLL_CTL_DEL;
            epoll_event ev;
            ev.events = EPOLLET | leftEvents;
            ev.data.ptr = ctx;
            epoll_ctl(epfd_, op, ctx->fd, &ev);
            if (realEvents & READ && ctx->readCtx.cb) {
                ctx->readCtx.scheduler->scheduler(ctx->readCtx.cb);
                --pendingEventCount_;
            }
            if (realEvents & WRITE && ctx->writeCtx.cb) {
                ctx->writeCtx.scheduler->scheduler(ctx->writeCtx.cb);
                --pendingEventCount_;
            }
        }
        Fiber::GetThis()->yield();
    }
}

bool IOManager::stopping() {
    return Scheduler::stopping() && pendingEventCount_ == 0;
}