// ================================================================
// LESSON 02: Bind 与 Connect — 谁是稳定方？
// ================================================================
//
// 在传统 socket 编程里，"服务端 bind，客户端 connect" 是固定规则。
// ZMQ 打破了这个约定——bind 和 connect 只代表「谁是稳定端点」，
// 与消息流方向无关。
//
// 基本规则：
//   bind    = "我在这里等，端点地址不变"
//   connect = "我去找你，你可以随时来去"
//
// Pub/Sub 的典型模式：
//
//   模式 A（最常见）：PUB bind ← SUB connect
//   ┌─────────┐          ┌──────────┐
//   │ PUB     │ bind     │ SUB      │
//   │ (稳定)  │──────────│ (可动)   │ connect
//   └─────────┘  :5555   └──────────┘
//
//   适用场景：一个数据源，多个消费者。发布者是稳定的服务。
//
//   模式 B（反向）：SUB bind ← PUB connect
//   ┌─────────┐          ┌──────────┐
//   │ SUB     │ bind     │ PUB      │
//   │ (聚合)  │──────────│ (动态)   │ connect
//   └─────────┘  :5556   └──────────┘
//
//   适用场景：多个数据源汇入同一个订阅者（如日志聚合）。
//
// 支持的传输协议（transport）：
//   inproc://name   进程内，零拷贝，最快，必须同一个 ctx
//   ipc:///path     同机器进程间（Unix domain socket，Windows 不支持）
//   tcp://addr:port 跨机器，最通用
//   pgm://…         组播（需要特殊网卡支持）
// ================================================================

#include <zmq.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <atomic>
#include "common.h"

using namespace zmq_learn;
using namespace std::chrono_literals;

void lesson_02() {
    print_header(2, "Bind and Connect",
        "bind/connect 决定的是「谁是稳定端点」，\n"
        "与消息流方向无关。ZMQ 还支持多种传输协议。");

    // ----------------------------------------------------------------
    // Step 1: 模式 A — PUB bind，SUB connect（最常见）
    // ----------------------------------------------------------------
    print_step(1, "模式 A：PUB bind ← SUB connect");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        // PUB 绑定，成为稳定端点
        // zmq_bind() 是同步的——返回后端口已监听
        int rc = zmq_bind(pub, "tcp://127.0.0.1:15601");
        print_check("PUB bind tcp://127.0.0.1:15601", rc == 0,
                    rc != 0 ? zmq_strerror(zmq_errno()) : "");

        // SUB connect，异步建立连接
        // zmq_connect() 是非阻塞的——TCP 握手在后台进行
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "tcp://127.0.0.1:15601");
        print_observe("zmq_connect() 立即返回，TCP 握手在后台异步完成。\n"
                      "连接未就绪时发送的消息会丢失（见 Lesson 04）。");

        std::this_thread::sleep_for(100ms);  // 等待连接建立

        zmq_send(pub, "A", 1, 0);
        int to = 300; zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
        char buf[8];
        int n = zmq_recv(sub, buf, sizeof(buf), 0);
        print_check("SUB 收到 PUB 发送的消息", n == 1 && buf[0] == 'A');

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 2: 模式 B — SUB bind，PUB connect（反向模式）
    // ----------------------------------------------------------------
    print_step(2, "模式 B：SUB bind ← PUB connect（日志聚合场景）");
    {
        void* ctx = zmq_ctx_new();
        void* sub = zmq_socket(ctx, ZMQ_SUB);
        void* pub = zmq_socket(ctx, ZMQ_PUB);

        // 这次是 SUB 绑定——SUB 是聚合中心，地址稳定
        // 使用 inproc 演示（概念与 tcp 完全相同，但连接建立更快）
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_bind(sub, "inproc://lesson02_reversed");

        // PUB connect——数据源可以随时加入或离开
        zmq_connect(pub, "inproc://lesson02_reversed");
        std::this_thread::sleep_for(10ms);

        zmq_send(pub, "B", 1, 0);
        int to = 500; zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
        char buf[8];
        int n = zmq_recv(sub, buf, sizeof(buf), 0);
        std::cout << "      反向模式结果: " << (n > 0 ? "收到消息 ✓" : "未收到（订阅传播时序问题，见下说明）") << "\n";
        print_observe("反向模式（SUB bind，PUB connect）下，\n"
                      "SUB 是稳定的聚合点，PUB 可以随时加入或离开。\n"
                      "注意：ZMQ 的订阅信息需要从 SUB 传播到 PUB，\n"
                      "在某些版本/配置下反向模式的传播时序可能需要更长时间。\n"
                      "生产代码建议用 XPUB/XSUB 代理实现可靠的反向聚合。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 3: inproc 传输——进程内，零拷贝，最快
    // ----------------------------------------------------------------
    print_step(3, "inproc:// — 进程内传输，同一个 context，最低延迟");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        // inproc 端点名称是任意字符串，不是端口号
        // 要求：bind 和 connect 必须使用同一个 ctx
        zmq_bind(pub,    "inproc://my_channel");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "inproc://my_channel");
        std::this_thread::sleep_for(5ms);  // inproc 连接几乎瞬时

        // 测量 inproc 的单程延迟
        int64_t t0 = now_us();
        zmq_send(pub, "X", 1, 0);
        int to = 300; zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
        char buf[4];
        zmq_recv(sub, buf, sizeof(buf), 0);
        int64_t latency = now_us() - t0;
        print_observe(("inproc 单程延迟约 " + std::to_string(latency) + " us（含打印开销）。\n"
                       "inproc 不走网络栈，消息直接在线程间交换，通常 < 5 us。").c_str());

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 4: 一个 PUB 可以被多个 SUB 同时 connect
    // ----------------------------------------------------------------
    print_step(4, "一个 bind 端点，接受多个 connect");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        zmq_bind(pub, "inproc://multi_connect");

        const int N = 3;
        void* subs[N];
        for (int i = 0; i < N; ++i) {
            subs[i] = zmq_socket(ctx, ZMQ_SUB);
            zmq_setsockopt(subs[i], ZMQ_SUBSCRIBE, "", 0);
            zmq_connect(subs[i], "inproc://multi_connect");
        }
        std::this_thread::sleep_for(10ms);

        zmq_send(pub, "broadcast", 9, 0);

        int received = 0;
        int to = 200;
        for (int i = 0; i < N; ++i) {
            zmq_setsockopt(subs[i], ZMQ_RCVTIMEO, &to, sizeof(to));
            char buf[16];
            if (zmq_recv(subs[i], buf, sizeof(buf), 0) > 0) ++received;
            zmq_close(subs[i]);
        }
        print_check("3 个 SUB 都收到了同一条消息",
                    received == N,
                    (std::to_string(received) + "/3 received").c_str());
        print_observe("PUB 自动向所有已连接的 SUB 广播。\n"
                      "添加或移除订阅者不需要修改发布者代码。");

        zmq_close(pub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 5: 一个 SUB 可以同时 connect 多个 PUB
    // ----------------------------------------------------------------
    print_step(5, "一个 SUB connect 两个不同的 PUB");
    {
        void* ctx = zmq_ctx_new();
        void* pub1 = zmq_socket(ctx, ZMQ_PUB);
        void* pub2 = zmq_socket(ctx, ZMQ_PUB);
        void* sub  = zmq_socket(ctx, ZMQ_SUB);

        zmq_bind(pub1, "inproc://src1");
        zmq_bind(pub2, "inproc://src2");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "inproc://src1");
        zmq_connect(sub, "inproc://src2");  // 同一个 sub，连两个 PUB
        std::this_thread::sleep_for(10ms);

        zmq_send(pub1, "from-pub1", 9, 0);
        zmq_send(pub2, "from-pub2", 9, 0);

        int to = 300;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
        int count = 0;
        char buf[16];
        while (zmq_recv(sub, buf, sizeof(buf), 0) > 0) ++count;

        print_check("SUB 从两个 PUB 各收到 1 条消息",
                    count == 2,
                    (std::to_string(count) + " 条").c_str());
        print_observe("一个 SUB 连多个 PUB 就是「扇入（fan-in）」模式，\n"
                      "Lesson 06 会专门讲解。");

        zmq_close(pub1); zmq_close(pub2); zmq_close(sub);
        zmq_ctx_destroy(ctx);
    }

    print_takeaway("bind=稳定端点，connect=动态端点；PUB 通常 bind；\n"
                   "  inproc最快、tcp最通用；一对多、多对一都支持。");
    print_footer();
}
