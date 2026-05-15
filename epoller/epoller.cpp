#include "epoller.h"
#include <cstring>
#include "channel.h"
#include<iostream>
using namespace std;

Epoller::Epoller() {
    epollFd = epoll_create1(0);
    if (epollFd < 0) {
        cerr << "epoll create failed" << endl;
    }else {
        cout << "epoller create success" << endl;
    }
    events_.resize(16);
}
Epoller::~Epoller() {
    close(epollFd);
    cout << "epoller destroyed" << endl;
}
vector<Channel*> Epoller::poll(int timeoutMs) {
    vector<Channel*> activechannels;
    int n=epoll_wait(epollFd,events_.data(),events_.size(),timeoutMs);
    if (n>0) {
        for (int i=0;i<n;i++) {
            Channel* ch=static_cast<Channel*>(events_[i].data.ptr);
            ch->setRevents(events_[i].events);
            activechannels.push_back(ch);
        }
        if (static_cast<size_t>(n)==events_.size()) {
            events_.resize(events_.size()*2);
        }
    }
    return activechannels;
}
void Epoller::updateChannel(Channel *channel) {
    int fd=channel->fd();
    int events=channel->events();
    epoll_event ev;
    memset(&ev,0,sizeof(ev));
    ev.events = events;
    ev.data.fd = fd;
    ev.data.ptr = channel;
    int op = (events==0) ? EPOLL_CTL_DEL : EPOLL_CTL_ADD;
    int n=epoll_ctl(epollFd,op,fd,&ev);
    if (n<0) {
        if (op==EPOLL_CTL_ADD&&errno==EEXIST) {
            if (epoll_ctl(epollFd,EPOLL_CTL_MOD,fd,&ev)<0) {
                cerr << "epoll_ctl mod failed" << endl;
            }
        }else if (op==EPOLL_CTL_DEL) {

        }else {
            cerr << "epoll_ctl add failed" << endl;
        }
    }
    return;
}
void Epoller::removeChannel(Channel* channel) {
    int fd=channel->fd();
    epoll_ctl(epollFd,EPOLL_CTL_DEL,fd,NULL);
    return;
}

