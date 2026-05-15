cmake_minimum_required(VERSION 3.17)
project(Raft_KV)

set(CMAKE_CXX_STANDARD 20)

add_executable(Raft_KV
        main.cpp
        epoller/epoller.cpp
        channel/channel.cpp
        event_loop/event_loop.cpp
        acceptor/acceptor.cpp
        tcp_connection/tcp_connection.cpp
        fiber/fiber.cpp
        scheduler/scheduler.cpp
        iomanager/iomanager.cpp
)

# 添加头文件搜索路径（让 #include <epoller.h> 和 #include <channel.h> 都能找到）
target_include_directories(Raft_KV PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/epoller
        ${CMAKE_CURRENT_SOURCE_DIR}/channel
        ${CMAKE_CURRENT_SOURCE_DIR}/event_loop
        ${CMAKE_CURRENT_SOURCE_DIR}/acceptor
        ${CMAKE_CURRENT_SOURCE_DIR}/tcp_connection
        ${CMAKE_CURRENT_SOURCE_DIR}/fiber
        ${CMAKE_CURRENT_SOURCE_DIR}/scheduler
        ${CMAKE_CURRENT_SOURCE_DIR}/iomanager
)