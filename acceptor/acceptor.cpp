#include "acceptor.h"
#include "event_loop.h"
#include <iostream>

Acceptor::Acceptor(Eventloop* loop, int port)
    : loop_(loop), listenFd_(-1) {
    listenFd_ = socket(AF_INET, SOCK_STREAM, 0);
    if (listenFd_ == -1) {
        std::cerr << "create socket failed" << std::endl;
        return;
    }

    sockaddr_in addr;
    bzero(&addr, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);

    if (bind(listenFd_, (sockaddr*)&addr, sizeof(addr)) == -1) {
        std::cerr << "bind failed" << std::endl;
        close(listenFd_);
        listenFd_ = -1;
        exit(1);
    }

    int opt = 1;
    setsockopt(listenFd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    if (listen(listenFd_, 1024) == -1) {
        std::cerr << "listen failed" << std::endl;
        close(listenFd_);
        listenFd_ = -1;
        exit(1);
    }

    int op = fcntl(listenFd_, F_GETFL);
    fcntl(listenFd_, F_SETFL, op | O_NONBLOCK);

    std::cout << "listenFd_: " << listenFd_ << std::endl;

    listenChannel_ = std::make_unique<Channel>(loop, listenFd_);
    listenChannel_->setReadCallback(std::bind(&Acceptor::handleRead, this));
    listenChannel_->enableReading();
}

Acceptor::~Acceptor() {
    if (listenFd_ != -1) {
        listenChannel_->disableReading();
        listenChannel_->remove();
        close(listenFd_);
    }
}

void Acceptor::setNewConnectionCallback(NewConnectionCallback cb) {
    newconnectionCallback_ = std::move(cb);
}

void Acceptor::handleRead() {
    sockaddr_in client;
    socklen_t clientLen = sizeof(client);
    int connFd = accept(listenFd_, (struct sockaddr*)&client, &clientLen);
    if (connFd == -1) {
        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            std::cerr << "accept failed: " << strerror(errno) << std::endl;
        }
        return;
    }

    int opt = fcntl(connFd, F_GETFL);
    fcntl(connFd, F_SETFL, opt | O_NONBLOCK);

    if (newconnectionCallback_) {
        newconnectionCallback_(connFd);
    } else {
        close(connFd);
    }
}