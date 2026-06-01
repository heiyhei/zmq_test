cmake_minimum_required(VERSION 3.16)
project(zmq_pubsub_learn CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# --- ZeroMQ 查找（跨平台）---
#
# 查找顺序：
#   1) pkg-config（Linux / MSYS2 / macOS-brew 都能命中）
#   2) find_path / find_library 回退，可通过缓存变量 ZMQ_ROOT 指定安装前缀
#      （例如 Windows/MSYS2:  -DZMQ_ROOT=C:/msys64/mingw64）
#
# 无论哪条路径命中，都对外暴露统一的 IMPORTED 目标 `libzmq`。

# Windows 默认仍指向 MSYS2/mingw64；其它平台默认走系统路径
if(NOT DEFINED ZMQ_ROOT AND WIN32)
    set(ZMQ_ROOT "C:/msys64/mingw64")
endif()

find_package(PkgConfig QUIET)
if(PkgConfig_FOUND)
    pkg_check_modules(PC_ZMQ QUIET libzmq)
endif()

find_path(ZMQ_INCLUDE_DIR zmq.h
    HINTS ${PC_ZMQ_INCLUDE_DIRS} "${ZMQ_ROOT}/include"
)
find_library(ZMQ_LIBRARY
    NAMES zmq libzmq
    HINTS ${PC_ZMQ_LIBRARY_DIRS} "${ZMQ_ROOT}/lib"
)

if(NOT ZMQ_INCLUDE_DIR OR NOT ZMQ_LIBRARY)
    message(FATAL_ERROR
        "未找到 ZeroMQ。请安装 libzmq，或通过 -DZMQ_ROOT=<安装前缀> 指定路径。\n"
        "  include = ${ZMQ_INCLUDE_DIR}\n"
        "  library = ${ZMQ_LIBRARY}")
endif()

add_library(libzmq UNKNOWN IMPORTED)
set_target_properties(libzmq PROPERTIES
    IMPORTED_LOCATION "${ZMQ_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${ZMQ_INCLUDE_DIR}"
)

message(STATUS "ZMQ include: ${ZMQ_INCLUDE_DIR}")
message(STATUS "ZMQ lib:     ${ZMQ_LIBRARY}")

# 线程库：Linux/类 Unix 上 std::thread 需要链接 pthread
# （Windows 上 Threads::Threads 为空目标，链接无副作用）
set(THREADS_PREFER_PTHREAD_FLAG ON)
find_package(Threads REQUIRED)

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
target_link_libraries(learn zmq_common libzmq Threads::Threads)

# --- 独立的 publisher / subscriber（供跨进程实验）---
add_executable(publisher  src/publisher.cpp  src/utils.cpp)
add_executable(subscriber src/subscriber.cpp src/utils.cpp)
add_executable(test_runner src/test_runner.cpp src/utils.cpp)
target_link_libraries(publisher  libzmq Threads::Threads)
target_link_libraries(subscriber libzmq Threads::Threads)
target_link_libraries(test_runner libzmq Threads::Threads)

# --- scope 场景验证（模拟 deptrum-scope 的共享内存+信号量 → ZMQ 替换）---
add_executable(scope_sim src/scope_sim.cpp src/utils.cpp)
target_link_libraries(scope_sim libzmq Threads::Threads)

# Windows 需要链接 ws2_32
if(WIN32)
    foreach(tgt learn publisher subscriber test_runner scope_sim)
        target_link_libraries(${tgt} ws2_32)
    endforeach()
endif()
