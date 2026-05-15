#include "event_loop.h"
#include <iostream>
#include <vector>

void Eventloop::loop() {
    while (!quit_) {
        std::vector<Channel*> activeChannel;
        activeChannel = poller_->poll(1000);
        if (!activeChannel.empty()) {
            for (const auto& channel : activeChannel) {
                channel->handleEvent();
            }
        }
    }
    std::cout << "epoller quit" << std::endl;
}