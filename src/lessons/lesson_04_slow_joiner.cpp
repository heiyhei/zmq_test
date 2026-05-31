// ================================================================
// LESSON 04: Slow Joiner Syndrome — ZMQ pub/sub 最高频的坑
// ================================================================
//
// 问题：zmq_connect() 不是同步的，它只是启动了后台连接。
// 当 zmq_connect() 返回时，TCP 握手尚未完成，消息还无法到达。
// 如果紧接着 zmq_send()，这些消息会被静默丢弃——没有错误，没有警告。
//
// 时间线：
//
//   0ms   zmq_connect() 返回（后台开始 TCP 握手）
//   ?ms   TCP 握手完成（取决于系统负载，通常 < 1ms 本地）
//   ?ms   ZMQ 内部订阅同步完成
//
//   如果在握手完成之前 zmq_send()：
//   ┌───────────────────────────────────────────────────────┐
//   │ 消息进入 PUB 的发送缓冲区，但此时没有已就绪的订阅者，  │
//   │ 消息被丢弃（PUB 的设计：宁可丢弃，也不阻塞）。         │
//   └───────────────────────────────────────────────────────┘
//
// 这就是「慢加入（Slow Joiner）」问题：订阅者加入得太晚，
// 错过了发布者已经发出的消息。
//
// 解决方案：
//   方案 1：sleep（简单，但不可靠——sleep 多久够？）
//   方案 2：REQ/REP 握手同步（可靠，推荐用于生产代码）
//   方案 3：让发布者周期性重发最新状态（适合实时数据流）
// ================================================================

#include <zmq.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <atomic>
#include "common.h"

using namespace zmq_learn;
using namespace std::chrono_literals;

// 辅助：非阻塞接收，返回实际收到的消息数
static int recv_all_nonblocking(void* sub, int timeout_ms) {
    int to = timeout_ms;
    zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
    char buf[64];
    int count = 0;
    while (zmq_recv(sub, buf, sizeof(buf), 0) > 0) ++count;
    return count;
}

void lesson_04() {
    print_header(4, "Slow Joiner Syndrome",
        "zmq_connect() 是异步的。在连接建立前发送的消息会被静默丢弃。\n"
        "这是 ZMQ pub/sub 最常见、最隐蔽的问题。");

    // ----------------------------------------------------------------
    // Step 1: 复现问题——连接后立即发送
    // ----------------------------------------------------------------
    print_step(1, "复现问题：connect() 后立即发送（无任何等待）");
    {
        const int N = 10;

        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        zmq_bind(pub, "tcp://127.0.0.1:15604");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "tcp://127.0.0.1:15604");
        // ★ 故意不等待，立即发送 ★

        char buf[8] = "msg";
        for (int i = 0; i < N; ++i)
            zmq_send(pub, buf, 3, 0);

        int received = recv_all_nonblocking(sub, 200);
        print_check("立即发送后收到 0 条消息（展示丢失）",
                    received == 0,
                    (std::to_string(received) + "/" + std::to_string(N) + " 条收到").c_str());
        print_observe("zmq_connect() 启动后台 TCP 握手后立即返回。\n"
                      "在握手完成（通常需要几毫秒~几十毫秒）之前，\n"
                      "PUB 找不到任何已就绪的订阅者，消息被静默丢弃。\n"
                      "这没有 errno，没有返回值报错——消息悄悄消失了。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 2: 方案一 — sleep 等待连接建立
    // ----------------------------------------------------------------
    print_step(2, "方案一：sleep 等待（简单但不精确）");
    {
        const int N = 5;

        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        zmq_bind(pub, "tcp://127.0.0.1:15605");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "tcp://127.0.0.1:15605");

        // 等待足够的时间让连接建立
        // 本机 loopback 通常 100ms 足够，但这个值无法跨环境保证
        std::this_thread::sleep_for(300ms);

        char buf[8] = "msg";
        for (int i = 0; i < N; ++i)
            zmq_send(pub, buf, 3, 0);

        int received = recv_all_nonblocking(sub, 300);
        print_check("sleep 300ms 后发送，收到全部消息",
                    received == N,
                    (std::to_string(received) + "/" + std::to_string(N)).c_str());
        print_observe("sleep 是最简单的解决方案，适合原型和测试。\n"
                      "生产代码不推荐：sleep 多久够？网络慢时不够，快时浪费。\n"
                      "这只是用「等足够久」规避问题，不是从根本上解决。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 3: 方案二 — REQ/REP 握手同步（可靠方案）
    // ----------------------------------------------------------------
    print_step(3, "方案二：REQ/REP 握手同步（可靠）");
    {
        // 思路：
        //   • 在 PUB/SUB 旁边建立一对 REQ/REP socket
        //   • SUB 完成 connect 后，用 REQ 向 PUB 发送一个 "READY" 信号
        //   • PUB 用 REP 回复确认，然后才开始发布数据
        //
        //   时序图：
        //
        //   SUB                          PUB
        //    │  zmq_connect(sub)           │
        //    │  zmq_connect(req, sync_ep) │
        //    │──── "READY" ──────────────>│  (REQ → REP)
        //    │<─── "GO" ─────────────────│
        //    │                            │──── 开始 zmq_send() ────>
        //    │<─── 消息流 ───────────────│

        const int N = 5;

        void* ctx = zmq_ctx_new();

        // 数据通道：PUB/SUB
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);
        zmq_bind(pub, "tcp://127.0.0.1:15606");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);

        // 同步通道：REP/REQ
        void* rep = zmq_socket(ctx, ZMQ_REP);
        void* req = zmq_socket(ctx, ZMQ_REQ);
        zmq_bind(rep, "tcp://127.0.0.1:15607");

        std::atomic<int> received{0};

        // SUB 端线程：先连接，然后握手，然后接收
        std::thread sub_thread([&]() {
            zmq_connect(sub, "tcp://127.0.0.1:15606");
            zmq_connect(req, "tcp://127.0.0.1:15607");
            std::this_thread::sleep_for(50ms);  // 等连接建立

            // 握手：告知 PUB "我准备好了"
            zmq_send(req, "READY", 5, 0);
            char ack[8];
            zmq_recv(req, ack, sizeof(ack), 0);  // 等待 "GO"

            // 现在才开始接收数据
            int to = 500;
            zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
            char buf[8];
            while (zmq_recv(sub, buf, sizeof(buf), 0) > 0) {
                ++received;
                if (received == N) break;
            }
        });

        // PUB 端：等待 SUB 就绪信号
        char rdy[8];
        zmq_recv(rep, rdy, sizeof(rdy), 0);  // 阻塞等 "READY"
        zmq_send(rep, "GO", 2, 0);           // 回复 "GO"

        // 握手完成，现在可以安全发送
        char buf[8] = "data";
        for (int i = 0; i < N; ++i)
            zmq_send(pub, buf, 4, 0);

        sub_thread.join();

        print_check("握手同步后发送，收到全部消息",
                    received == N,
                    (std::to_string(received.load()) + "/" + std::to_string(N)).c_str());
        print_observe("握手同步是最可靠的方案：\n"
                      "  1. SUB 连接后通过 REQ 通知 PUB 自己已就绪\n"
                      "  2. PUB 确认后才开始发布\n"
                      "  3. 无论网络延迟多少，都不会丢消息\n"
                      "代价：增加了一次 REQ/REP 往返的启动延迟。");

        zmq_close(pub); zmq_close(sub);
        zmq_close(rep); zmq_close(req);
        zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 4: 方案三 — 发布者周期性重发最新状态
    // ----------------------------------------------------------------
    print_step(4, "方案三：周期性重发最新状态（适合实时数据流）");
    {
        // 对于「价格行情」「传感器读数」等场景，
        // 发布者不发布「事件」，而是发布「当前状态」，
        // 并每隔一段时间重发一次。
        //
        // 新加入的订阅者等一个周期就能得到最新状态，
        // 不需要握手，不需要 sleep 足够长。
        //
        // 这是 ZMQ 官方推荐的「状态发布」设计模式。

        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);
        zmq_bind(pub, "inproc://lesson04_periodic");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "STATE", 5);

        std::atomic<bool> running{true};
        int64_t state_value = 42;

        // 发布者线程：每 50ms 重发一次当前状态
        std::thread pub_thread([&]() {
            while (running) {
                char buf[32];
                int len = snprintf(buf, sizeof(buf), "STATE=%lld",
                                   (long long)state_value);
                zmq_send(pub, buf, len, 0);
                std::this_thread::sleep_for(50ms);
            }
        });

        // 订阅者：晚 200ms 才 connect（模拟「慢加入」）
        std::this_thread::sleep_for(200ms);
        zmq_connect(sub, "inproc://lesson04_periodic");

        // 只需等一个发布周期（50ms）就能收到
        std::this_thread::sleep_for(100ms);

        int to = 200;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
        char buf[32] = {};
        int n = zmq_recv(sub, buf, sizeof(buf), 0);

        running = false;
        pub_thread.join();

        print_check("晚加入的 SUB 在一个周期内得到最新状态",
                    n > 0 && std::string(buf, n).find("STATE=") == 0,
                    n > 0 ? std::string(buf, n).c_str() : "无消息");
        print_observe("适合「最新状态」场景：价格、位置、配置等。\n"
                      "订阅者不需要接收历史消息，等一个周期即可同步。\n"
                      "缺点：如果事件很稀少，等待时间可能很长。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    print_takeaway("connect() 异步，立即发送必丢消息；生产代码用握手同步；\n"
                   "  状态类数据用周期重发规避慢加入问题。");
    print_footer();
}
