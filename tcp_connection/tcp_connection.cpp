#include "tcp_connection.h"
#include <fcntl.h>
#include <unistd.h>
#include <errno.h>
#include <iostream>
#include <cstring>
#include "event_loop.h"

TcpConnection::TcpConnection(int fd, Eventloop* loop)
    : fd_(fd), loop_(loop), channel_(loop, fd) {
    int op = fcntl(fd, F_GETFL);
    op |= O_NONBLOCK;
    fcntl(fd, F_SETFL, op);
    channel_.setReadCallback(std::bind(&TcpConnection::handleRead, this));
    channel_.setWriteCallback(std::bind(&TcpConnection::handleWrite, this));
    channel_.enableReading();
    std::cout << "TcpConnection created, fd=" << fd_ << std::endl;
}

TcpConnection::~TcpConnection() {
    if (fd_ >= 0) {
        channel_.disableAll();
        channel_.remove();
        close(fd_);
        fd_ = -1;
        std::cout << "TcpConnection destructed, fd closed" << std::endl;
    }
}

void TcpConnection::handleRead() {
    char buffer[1024];
    int bytes = read(fd_, buffer, sizeof(buffer));
    if (bytes > 0) {
        inputBuffer_.append(buffer, bytes);
        std::cout << inputBuffer_ << std::endl;
        send(inputBuffer_);
        inputBuffer_.clear();
    } else if (bytes == 0) {
        handleclose();
    } else {
        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            std::cerr << "TcpConnection::handleRead() ERROR: " << strerror(errno) << std::endl;
        }
    }
}

void TcpConnection::send(const std::string& msg) {
    outputBuffer_.append(msg);
    if (!outputBuffer_.empty()) {
        channel_.enableWriting();
    }
}

void TcpConnection::handleWrite() {
    if (outputBuffer_.empty()) {
        channel_.disableWriting();
        return;
    }
    int bytes = write(fd_, outputBuffer_.data(), outputBuffer_.size());
    if (bytes > 0) {
        outputBuffer_.erase(0, bytes);
        if (outputBuffer_.empty()) {
            channel_.disableWriting();
        }
    } else {
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return;
        } else {
            std::cerr << "TcpConnection::handleWrite() ERROR: " << strerror(errno) << std::endl;
            handleclose();
        }
    }
}

void TcpConnection::handleclose() {
    if (fd_ > -1) {
        channel_.disableAll();
        channel_.remove();
        close(fd_);
        fd_ = -1;
        std::cout << "TcpConnection closed: " << fd_ << std::endl;
        delete this;
    }
}