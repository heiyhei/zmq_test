// ================================================================
// LESSON 01: Context 与 Socket — ZMQ 的基本架构
// ================================================================
//
// 在动手写 pub/sub 之前，必须理解 ZMQ 的两层结构：
//
//   应用线程层
//   ┌──────────────────────────────────────────────────┐
//   │  Socket (PUB)    Socket (SUB)    Socket (REQ) …  │
//   │       ↑               ↑               ↑          │
//   │       └───────────────┴───────────────┘          │
//   │                   Context                        │
//   │   ┌──────────────────────────────────────────┐   │
//   │   │  I/O Thread（真正做 TCP 收发的后台线程）  │   │
//   │   └──────────────────────────────────────────┘   │
//   └──────────────────────────────────────────────────┘
//
// Context（上下文）：
//   • 整个进程的消息基础设施。管理 I/O 线程、内部管道。
//   • 通常一个进程只需一个 context。
//   • 线程安全：可在多线程间共享同一个 context。
//   • zmq_ctx_new() 创建，zmq_ctx_destroy() 销毁。
//
// Socket（套接字）：
//   • 从 context 创建，有强类型（PUB / SUB / REQ / REP …）。
//   • 不是线程安全的——同一个 socket 只能由一个线程使用。
//   • 一个 socket 可同时连接多个端点（一对多/多对多）。
//
// PUB socket（发布者）：
//   • 只能发送，不能接收。
//   • zmq_send() 永不阻塞——缓冲区满时丢弃消息，不会卡住发布者。
//   • 自动向所有已连接且订阅匹配的 SUB 广播消息（每人一份拷贝）。
//
// SUB socket（订阅者）：
//   • 只能接收，不能发送。
//   • ★ 必须先调用 zmq_setsockopt(ZMQ_SUBSCRIBE, …) ★
//     如果不设置任何订阅，永远收不到任何消息。这是初学者最高频的坑。
//   • 订阅是前缀匹配（详见 Lesson 03）。
// ================================================================

#include <zmq.h>
#include <iostream>
#include <thread>
#include <chrono>
#include "common.h"

using namespace zmq_learn;
using namespace std::chrono_literals;

void lesson_01() {
    print_header(1, "Context and Sockets",
        "ZMQ 不是裸 socket 的封装，而是完整的异步消息框架。\n"
        "理解 Context → Socket 的两层结构是学习一切的起点。");

    // ----------------------------------------------------------------
    // Step 1: 创建 Context
    // ----------------------------------------------------------------
    print_step(1, "zmq_ctx_new() — 创建上下文");
    {
        void* ctx = zmq_ctx_new();
        // ctx 现在持有：
        //   • 1个后台 I/O 线程（默认值，可通过 ZMQ_IO_THREADS 调整）
        //   • 内部 socket 表
        //   • 进程内通信基础设施（inproc 传输层）
        print_observe("ctx 已创建，后台 I/O 线程已启动");

        // 查询默认 I/O 线程数
        int io_threads = zmq_ctx_get(ctx, ZMQ_IO_THREADS);
        std::cout << "      → 默认 I/O 线程数: " << io_threads
                  << "（高吞吐场景可调大，inproc 通信不占用 I/O 线程）\n";

        zmq_ctx_destroy(ctx);
        print_observe("ctx 已销毁，所有后台资源释放");
    }

    // ----------------------------------------------------------------
    // Step 2: 创建 PUB socket，观察其属性
    // ----------------------------------------------------------------
    print_step(2, "ZMQ_PUB socket — 发布者");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);

        // PUB socket 只能调用 zmq_send()，调用 zmq_recv() 会报错
        char buf[16] = "hello";
        int rc = zmq_recv(pub, buf, sizeof(buf), ZMQ_DONTWAIT);
        print_check("PUB socket 调用 zmq_recv() 应失败",
                    rc == -1 && zmq_errno() == ENOTSUP,
                    ("errno=" + std::to_string(zmq_errno()) +
                     " (" + zmq_strerror(zmq_errno()) + ")").c_str());
        print_observe("PUB socket 是单向的——只允许发送。\n"
                      "ZMQ 在 socket 类型层面强制了通信契约，\n"
                      "尝试越界操作会立即报 ENOTSUP。");

        zmq_close(pub);
        zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 3: 创建 SUB socket，演示"必须订阅"规则
    // ----------------------------------------------------------------
    print_step(3, "ZMQ_SUB socket — 订阅者，演示忘记订阅的后果");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        zmq_bind(pub,    "inproc://lesson01_nosub");
        zmq_connect(sub, "inproc://lesson01_nosub");
        // ★ 故意不调用 ZMQ_SUBSCRIBE ★

        std::this_thread::sleep_for(10ms);

        // 发一条消息
        zmq_send(pub, "hello", 5, 0);

        // 用非阻塞 recv 检查有没有消息
        int timeout = 0;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &timeout, sizeof(timeout));
        char buf[32];
        int n = zmq_recv(sub, buf, sizeof(buf), 0);

        print_check("未订阅时收不到任何消息（n == -1）",
                    n == -1,
                    n == -1 ? "recv 返回 EAGAIN（无消息）"
                            : ("意外收到了消息，长度=" + std::to_string(n)).c_str());
        print_observe("SUB socket 的初始状态是「拒绝一切消息」。\n"
                      "必须显式调用 zmq_setsockopt(sub, ZMQ_SUBSCRIBE, prefix, len)\n"
                      "才能打开接收开关。用空字符串 \"\" 订阅所有消息。");

        zmq_close(pub);
        zmq_close(sub);
        zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 4: 正确创建、使用、销毁 PUB/SUB 对
    // ----------------------------------------------------------------
    print_step(4, "完整的正确用法：创建→绑定→订阅→收发→清理");
    {
        void* ctx = zmq_ctx_new();

        // ① 创建 socket
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        // ② PUB 绑定端点（PUB 通常是稳定方，详见 Lesson 02）
        zmq_bind(pub, "inproc://lesson01_correct");

        // ③ SUB 订阅——在 connect 之前或之后设置均可
        //    空字符串 "" 表示接收所有消息
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);

        // ④ SUB 连接到 PUB
        zmq_connect(sub, "inproc://lesson01_correct");

        // ⑤ 等待连接建立（Lesson 04 会详细讲这个等待的必要性）
        std::this_thread::sleep_for(10ms);

        // ⑥ 发送
        const char* msg = "hello zmq";
        zmq_send(pub, msg, 9, 0);

        // ⑦ 接收
        int timeout = 500;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &timeout, sizeof(timeout));
        char buf[32] = {};
        int n = zmq_recv(sub, buf, sizeof(buf), 0);

        print_check("发送并接收一条消息",
                    n == 9 && std::string(buf, n) == "hello zmq",
                    ("收到: \"" + std::string(buf, n > 0 ? n : 0) + "\"").c_str());

        // ⑧ 销毁顺序：先关 socket，再销毁 context
        //    反过来会导致 zmq_ctx_destroy() 挂起（Lesson 10 会详解）
        zmq_close(pub);
        zmq_close(sub);
        zmq_ctx_destroy(ctx);  // 所有 socket 都关了才能正常返回

        print_observe("清理顺序：zmq_close(每个socket) → zmq_ctx_destroy(ctx)。\n"
                      "如果有 socket 还开着，zmq_ctx_destroy() 会一直阻塞等待。");
    }

    print_takeaway("一个进程一个 ctx；socket 有类型约束；SUB 必须先订阅。");
    print_footer();
}
