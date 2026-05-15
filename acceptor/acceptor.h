#ifndef RAFT_KV_ACCEPTOR_H
#define RAFT_KV_ACCEPTOR_H

#include <memory>
#include <functional>
#include <arpa/inet.h>
#include <fcntl.h>
#include <unistd.h>
#include <cstring>
#include <iostream>
#include "channel.h"

class Eventloop;

class Acceptor {
public:
    using NewConnectionCallback = std::function<void(int sockfd)>;
    Acceptor(Eventloop* loop, int port);
    ~Acceptor();
    void setNewConnectionCallback(NewConnectionCallback cb);

private:
    void handleRead();

    Eventloop* loop_;
    int listenFd_;
    std::unique_ptr<Channel> listenChannel_;
    NewConnectionCallback newconnectionCallback_;
};

#endif //RAFT_KV_ACCEPTOR_H
