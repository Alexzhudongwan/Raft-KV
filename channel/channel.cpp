#include "channel.h"

#include "event_loop.h"
#include <functional>

Channel::Channel(Eventloop* loop,int fd):loop_(loop),fd_(fd),events_(0),revents_(0) {

}

Channel::~Channel() {
    remove();
}

void Channel::remove() {
    loop_->removeChannel(this);
}
void Channel::update() {
    loop_->updateChannel(this);
}

int Channel::fd() const { return fd_;}

int Channel::events() const { return events_;}

void Channel::setEvents(int events) {
    events_ = events;
}

void Channel::setRevents(int revents) {
    revents_ = revents;
}

void Channel::setReadCallback(EventCallback cb) {
    readCallback_ = std::move(cb);
}
void Channel::setWriteCallback(EventCallback cb) {
    writeCallback_ = std::move(cb);
}
void Channel::setCloseCallback(EventCallback cb) {
    closeCallback_ = std::move(cb);
}
void Channel::setErrorCallback(EventCallback cb) {
    errorCallback_ = std::move(cb);
}

void Channel::handleEvent() {
    if (revents_ & (EPOLLIN|EPOLLPRI)) {
        if (readCallback_) {
            readCallback_();
        }
    }
    if (revents_ & (EPOLLOUT)) {
        if (writeCallback_) {
            writeCallback_();
        }
    }
    if (revents_ & (EPOLLHUP|EPOLLERR)) {
        if (errorCallback_) {
            errorCallback_();
        }
    }
    if ((revents_ & EPOLLRDHUP)&&!(revents_& EPOLLIN)) {
        if (closeCallback_) {
            closeCallback_();
        }
    }
}
void Channel::enableReading() {
    events_ |= (EPOLLIN|EPOLLPRI);
    update();
}
void Channel::enableWriting() {
    events_ |= EPOLLOUT;
    update();
}
void Channel::disableReading() {
    events_ &= ~(EPOLLIN|EPOLLPRI);
    update();
}
void Channel::disableWriting() {
    events_ &= ~EPOLLOUT;
    update();
}
void Channel::disableAll() {
    events_ = 0;
    update();
}






