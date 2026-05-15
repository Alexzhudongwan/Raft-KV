#ifndef RAFT_KV_TCP_CONNECTION_H
#define RAFT_KV_TCP_CONNECTION_H

#include "channel.h"
#include <string>
#include <functional>

class Eventloop;

class TcpConnection{
public:
    TcpConnection(int fd,Eventloop *loop);
    ~TcpConnection();
    void send(const std::string& msg);
private:

    void handleRead();
    void handleWrite();
    void handleclose();

    int fd_;
    Channel channel_;
    Eventloop *loop_;
    std::string inputBuffer_;
    std::string outputBuffer_;
};

#endif //RAFT_KV_TCP_CONNECTION_H
