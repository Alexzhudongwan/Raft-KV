#ifndef RAFT_KV_CHANNEL_H
#define RAFT_KV_CHANNEL_H

#include <sys/epoll.h>
#include <functional>

class Eventloop;

class Channel {
public:
    using EventCallback=std::function<void()>;

    Channel(Eventloop* loop,int fd);
    ~Channel();

    int fd() const;
    int events() const;
    void setEvents(int events);
    //设置回调函数
    void setRevents(int revents);
    void setReadCallback(EventCallback cb);
    void setWriteCallback(EventCallback cb);
    void setCloseCallback(EventCallback cb);
    void setErrorCallback(EventCallback cb);
    //启用和禁用事件监听
    void enableReading();
    void disableReading();
    void enableWriting();
    void disableWriting();
    void disableAll();
    //状态查询
    bool isNoneEvent() const {return events_==0; }
    bool isWriting() const {return events_&EPOLLOUT; }
    bool isReading() const {return events_&(EPOLLIN|EPOLLPRI); }
    //处理就绪事件
    void handleEvent();
    //将自身从Eventloop移除
    void remove();
private:

    void update();//通知 EventLoop 更新 epoll 中的事件

    Eventloop *loop_;
    int fd_;
    int events_;
    int revents_;
    EventCallback readCallback_;
    EventCallback writeCallback_;
    EventCallback closeCallback_;
    EventCallback errorCallback_;
};

#endif //RAFT_KV_CHANNEL_H
