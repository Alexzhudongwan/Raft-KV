#ifndef RAFT_KV_EVENT_LOOP_H
#define RAFT_KV_EVENT_LOOP_H

#include <iostream>
#include <atomic>
#include <memory>
#include "channel.h"
#include "epoller.h"

class Eventloop {
public:
    Eventloop() : quit_(false), poller_(std::make_unique<Epoller>()) {}

    void loop();
    void quit() { quit_ = true; }
    void updateChannel(Channel* ch) { poller_->updateChannel(ch); }
    void removeChannel(Channel* ch) { poller_->removeChannel(ch); }

private:
    std::atomic<bool> quit_;
    std::unique_ptr<Epoller> poller_;
};




#endif //RAFT_KV_EVENT_LOOP_H
