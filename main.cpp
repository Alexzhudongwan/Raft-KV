#include <iostream>
#include <thread>
#include <chrono>
#include <cstring>
#include <cerrno>
#include <unistd.h>
#include <fcntl.h>
#include "iomanager.h"

void onStdinRead() {
    std::cout << "onStdinRead called!" << std::endl;
    char buf[256];
    ssize_t n = read(STDIN_FILENO, buf, sizeof(buf) - 1);
    if (n > 0) {
        buf[n] = '\0';
        std::cout << "You typed: " << buf;
    } else if (n == 0) {
        std::cout << "EOF reached" << std::endl;
    } else {
        std::cout << "Read error: " << strerror(errno) << std::endl;
    }
}

void testTask() {
    std::cout << "testTask started in thread " << std::this_thread::get_id() << std::endl;
    for (int i = 0; i < 5; ++i) {
        std::cout << "testTask iteration " << i << std::endl;
        std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    }
}

int main() {
    int flags = fcntl(STDIN_FILENO, F_GETFL, 0);
    fcntl(STDIN_FILENO, F_SETFL, flags | O_NONBLOCK);

    std::cout << "Creating IOManager..." << std::endl;
    IOManager iom(2, false);

    std::cout << "Adding event for stdin..." << std::endl;
    int ret = iom.addEvent(STDIN_FILENO, IOManager::READ, onStdinRead);
    if (ret < 0) {
        std::cout << "Failed to add event: " << strerror(errno) << std::endl;
    } else {
        std::cout << "Event added successfully" << std::endl;
    }

    iom.schedule(testTask);

    std::cout << "Type something and press Enter..." << std::endl;
    std::cout << "Main thread: " << std::this_thread::get_id() << std::endl;

    for (int i = 0; i < 10; ++i) {
        std::cout << "Main thread waiting: " << (10 - i) << " seconds left" << std::endl;
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    std::cout << "Exiting..." << std::endl;
    return 0;
}