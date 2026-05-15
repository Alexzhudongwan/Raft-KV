#ifndef RAFT_KV_EPOLLER_H
#define RAFT_KV_EPOLLER_H

#include<sys/epoll.h>
#include<unistd.h>
#include<stdint.h>
#include<vector>

class Channel;

class Epoller{
public:
    Epoller();
    ~Epoller();
    void updateChannel(Channel* channel);
    void removeChannel(Channel* channel);
    std::vector<Channel*> poll(int timeoutMs);//等待事件发生，返回就绪的文件描述符数量
private:
    int epollFd;
    std::vector<epoll_event> events_;
};

#endif //RAFT_KV_EPOLLER_H
