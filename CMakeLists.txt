cmake_minimum_required(VERSION 3.16)
project(zmq_pubsub_learn CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# --- ZeroMQ（使用 MSYS2/mingw64）---
set(MSYS2_MINGW64 "C:/msys64/mingw64")

find_path(ZMQ_INCLUDE_DIR zmq.h
    HINTS "${MSYS2_MINGW64}/include"
    REQUIRED
)
find_library(ZMQ_LIBRARY
    NAMES zmq libzmq
    HINTS "${MSYS2_MINGW64}/lib"
    REQUIRED
)

add_library(libzmq UNKNOWN IMPORTED)
set_target_properties(libzmq PROPERTIES
    IMPORTED_LOCATION "${ZMQ_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${ZMQ_INCLUDE_DIR}"
)

message(STATUS "ZMQ include: ${ZMQ_INCLUDE_DIR}")
message(STATUS "ZMQ lib:     ${ZMQ_LIBRARY}")

include_directories(include ${ZMQ_INCLUDE_DIR})

# --- 共享工具库 ---
add_library(zmq_common STATIC
    src/common.cpp
)
target_include_directories(zmq_common PUBLIC include)
target_link_libraries(zmq_common libzmq)

# --- 学习教程主程序 ---
add_executable(learn
    src/main.cpp
    src/lessons/lesson_01_context_socket.cpp
    src/lessons/lesson_02_bind_connect.cpp
    src/lessons/lesson_03_subscriptions.cpp
    src/lessons/lesson_04_slow_joiner.cpp
    src/lessons/lesson_05_fanout.cpp
    src/lessons/lesson_06_fanin.cpp
    src/lessons/lesson_07_hwm.cpp
    src/lessons/lesson_08_ordering.cpp
    src/lessons/lesson_09_performance.cpp
    src/lessons/lesson_10_shutdown.cpp
    src/lessons/lesson_11_errors.cpp
)
target_link_libraries(learn zmq_common libzmq)

# --- 独立的 publisher / subscriber（供跨进程实验）---
add_executable(publisher  src/publisher.cpp  src/utils.cpp)
add_executable(subscriber src/subscriber.cpp src/utils.cpp)
target_link_libraries(publisher  libzmq)
target_link_libraries(subscriber libzmq)

# Windows 需要链接 ws2_32
if(WIN32)
    foreach(tgt learn publisher subscriber)
        target_link_libraries(${tgt} ws2_32)
    endforeach()
endif()
