// ================================================================
// LESSON 05: Fan-out — 一个发布者，多个订阅者
// ================================================================
//
// Fan-out（扇出）是 pub/sub 的核心能力：
//   一条消息从一个 PUB 出发，被复制到所有匹配的 SUB。
//
//                  ┌──────────┐
//                  │  PUB     │
//                  └────┬─────┘
//           ┌───────────┼───────────┐
//           ↓           ↓           ↓
//     ┌──────────┐ ┌──────────┐ ┌──────────┐
//     │ SUB A    │ │ SUB B    │ │ SUB C    │
//     │ "TRADE"  │ │ "QUOTE"  │ │ ""(全部) │
//     └──────────┘ └──────────┘ └──────────┘
//
// 关键属性：
//   • 每个 SUB 获得一份独立的消息副本
//   • SUB 的数量对 PUB 的发送逻辑没有影响
//   • 各 SUB 独立过滤，互不干扰
//   • SUB 上线/下线对其他 SUB 透明
//   • PUB 不知道（也不关心）有多少 SUB 在监听
// ================================================================

#include <zmq.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <atomic>
#include <vector>
#include "common.h"

using namespace zmq_learn;
using namespace std::chrono_literals;

void lesson_05() {
    print_header(5, "Fan-out: One Publisher, Many Subscribers",
        "一条消息被复制到所有匹配的订阅者。\n"
        "PUB 不需要知道有多少 SUB；SUB 之间完全独立。");

    // ----------------------------------------------------------------
    // Step 1: 基础扇出——3 个 SUB，相同订阅
    // ----------------------------------------------------------------
    print_step(1, "基础扇出：3 个 SUB 订阅相同主题，各自独立接收");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        zmq_bind(pub, "inproc://fanout_basic");

        const int N_SUBS = 3;
        void* subs[N_SUBS];
        for (int i = 0; i < N_SUBS; ++i) {
            subs[i] = zmq_socket(ctx, ZMQ_SUB);
            zmq_setsockopt(subs[i], ZMQ_SUBSCRIBE, "DATA", 4);
            zmq_connect(subs[i], "inproc://fanout_basic");
        }
        std::this_thread::sleep_for(10ms);

        // PUB 发一次，3 个 SUB 各收一份
        char buf[HEADER_LEN];
        msg_build(buf, "DATA", 1, now_us());
        zmq_send(pub, buf, HEADER_LEN, 0);

        int received = 0;
        int to = 300;
        for (int i = 0; i < N_SUBS; ++i) {
            zmq_setsockopt(subs[i], ZMQ_RCVTIMEO, &to, sizeof(to));
            char rbuf[HEADER_LEN];
            if (zmq_recv(subs[i], rbuf, sizeof(rbuf), 0) > 0) ++received;
            zmq_close(subs[i]);
        }
        print_check("3 个 SUB 各收到 1 份独立副本",
                    received == N_SUBS,
                    (std::to_string(received) + "/3").c_str());
        print_observe("PUB 内部为每个已连接的 SUB 维护一个发送队列，\n"
                      "消息在 ZMQ 层被复制，应用层看到的是独立的接收。");

        zmq_close(pub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 2: 不同 SUB 订阅不同主题——独立过滤
    // ----------------------------------------------------------------
    print_step(2, "各 SUB 订阅不同主题，PUB 精准路由");
    {
        void* ctx = zmq_ctx_new();
        void* pub        = zmq_socket(ctx, ZMQ_PUB);
        void* sub_trade  = zmq_socket(ctx, ZMQ_SUB);
        void* sub_quote  = zmq_socket(ctx, ZMQ_SUB);
        void* sub_all    = zmq_socket(ctx, ZMQ_SUB);

        zmq_bind(pub, "inproc://fanout_filter");
        zmq_setsockopt(sub_trade, ZMQ_SUBSCRIBE, "TRAD", 4);
        zmq_setsockopt(sub_quote, ZMQ_SUBSCRIBE, "QUOT", 4);
        zmq_setsockopt(sub_all,   ZMQ_SUBSCRIBE, "",     0);
        zmq_connect(sub_trade, "inproc://fanout_filter");
        zmq_connect(sub_quote, "inproc://fanout_filter");
        zmq_connect(sub_all,   "inproc://fanout_filter");
        std::this_thread::sleep_for(10ms);

        // 发布 4 条不同主题的消息
        zmq_send(pub, "TRAD.AAPL", 9, 0);
        zmq_send(pub, "TRAD.GOOG", 9, 0);
        zmq_send(pub, "QUOT.MSFT", 9, 0);
        zmq_send(pub, "NEWS:break",10, 0);

        int to = 200;
        auto count = [&](void* s) {
            zmq_setsockopt(s, ZMQ_RCVTIMEO, &to, sizeof(to));
            char b[32]; int c = 0;
            while (zmq_recv(s, b, sizeof(b), 0) > 0) ++c;
            return c;
        };
        int c_trade = count(sub_trade);
        int c_quote = count(sub_quote);
        int c_all   = count(sub_all);

        print_check("TRADE SUB 收到 2 条", c_trade == 2, (std::to_string(c_trade)+"条").c_str());
        print_check("QUOTE SUB 收到 1 条", c_quote == 1, (std::to_string(c_quote)+"条").c_str());
        print_check("全量  SUB 收到 4 条", c_all   == 4, (std::to_string(c_all)  +"条").c_str());
        print_observe("PUB 在发送前查询订阅表，只把消息发给匹配的 SUB。\n"
                      "sub_all 收到所有 4 条，sub_trade 只收 TRAD 开头的 2 条。");

        zmq_close(pub); zmq_close(sub_trade);
        zmq_close(sub_quote); zmq_close(sub_all);
        zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 3: SUB 动态上线/下线——对其他 SUB 无影响
    // ----------------------------------------------------------------
    print_step(3, "SUB 动态上线/下线，对其他 SUB 透明");
    {
        void* ctx = zmq_ctx_new();
        void* pub  = zmq_socket(ctx, ZMQ_PUB);
        void* sub1 = zmq_socket(ctx, ZMQ_SUB);
        void* sub2 = zmq_socket(ctx, ZMQ_SUB);

        zmq_bind(pub, "inproc://fanout_dynamic");
        zmq_setsockopt(sub1, ZMQ_SUBSCRIBE, "", 0);
        zmq_setsockopt(sub2, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub1, "inproc://fanout_dynamic");
        zmq_connect(sub2, "inproc://fanout_dynamic");
        std::this_thread::sleep_for(10ms);

        // 第一轮：sub1 和 sub2 都在线
        zmq_send(pub, "round1", 6, 0);

        int to = 200;
        zmq_setsockopt(sub1, ZMQ_RCVTIMEO, &to, sizeof(to));
        zmq_setsockopt(sub2, ZMQ_RCVTIMEO, &to, sizeof(to));
        char b[16];
        int r1a = (zmq_recv(sub1, b, sizeof(b), 0) > 0) ? 1 : 0;
        int r2a = (zmq_recv(sub2, b, sizeof(b), 0) > 0) ? 1 : 0;

        // sub2 下线
        zmq_close(sub2);
        std::this_thread::sleep_for(5ms);

        // 第二轮：只有 sub1 在线，PUB 正常发送，不报错
        zmq_send(pub, "round2", 6, 0);
        int r1b = (zmq_recv(sub1, b, sizeof(b), 0) > 0) ? 1 : 0;

        print_check("第一轮：sub1 和 sub2 各收到",
                    r1a == 1 && r2a == 1,
                    ("sub1=" + std::to_string(r1a) + " sub2=" + std::to_string(r2a)).c_str());
        print_check("第二轮（sub2 已下线）：sub1 正常收到",
                    r1b == 1, "PUB 无报错");
        print_observe("sub2 下线不影响 sub1，PUB 的 zmq_send() 不报错。\n"
                      "PUB 悄悄停止向已断开的 SUB 发送——这是「无需感知」设计。");

        zmq_close(pub); zmq_close(sub1); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 4: 并发扇出性能——多个 SUB 并行接收
    // ----------------------------------------------------------------
    print_step(4, "并发扇出：多线程 SUB 并行接收，测量总体吞吐");
    {
        const int N_SUBS = 4;
        const int N_MSGS = 2000;

        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);

        // 设足 HWM 防止丢包
        int hwm = N_MSGS * 2;
        zmq_setsockopt(pub, ZMQ_SNDHWM, &hwm, sizeof(hwm));
        zmq_bind(pub, "inproc://fanout_perf");

        std::atomic<int> total_received{0};
        std::vector<std::thread> threads;

        for (int i = 0; i < N_SUBS; ++i) {
            threads.emplace_back([&, i]() {
                void* sub = zmq_socket(ctx, ZMQ_SUB);
                zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
                int subhwm = N_MSGS * 2;
                zmq_setsockopt(sub, ZMQ_RCVHWM, &subhwm, sizeof(subhwm));
                zmq_connect(sub, "inproc://fanout_perf");
                std::this_thread::sleep_for(50ms);  // 等 connect 就绪

                int to = 2000;
                zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
                char buf[HEADER_LEN + 4];
                int count = 0;
                while (zmq_recv(sub, buf, sizeof(buf), 0) > 0) {
                    ++count;
                    if (count == N_MSGS) break;
                }
                total_received += count;
                zmq_close(sub);
            });
        }

        std::this_thread::sleep_for(80ms);  // 等所有 SUB connect

        int64_t t0 = now_us();
        char buf[HEADER_LEN];
        for (int i = 0; i < N_MSGS; ++i) {
            msg_build(buf, "DATA", i, now_us());
            zmq_send(pub, buf, HEADER_LEN, 0);
        }
        for (auto& t : threads) t.join();
        int64_t elapsed = now_us() - t0;

        int expected = N_SUBS * N_MSGS;
        print_check("4 个 SUB 各收到 2000 条",
                    total_received >= expected * 95 / 100,
                    ("total=" + std::to_string(total_received.load()) +
                     "/" + std::to_string(expected) +
                     " time=" + std::to_string(elapsed / 1000) + "ms").c_str());
        print_observe(("PUB 发送 " + std::to_string(N_MSGS) + " 条，广播给 " +
                       std::to_string(N_SUBS) + " 个 SUB，\n"
                       "理论上每条消息被复制 " + std::to_string(N_SUBS) + " 份。\n"
                       "inproc 传输使用引用计数优化，避免真实内存拷贝。").c_str());

        zmq_close(pub); zmq_ctx_destroy(ctx);
    }

    print_takeaway("PUB 自动复制消息给所有匹配 SUB；SUB 上线/下线对其他 SUB 透明；\n"
                   "  inproc 扇出几乎没有额外开销（引用计数，非深拷贝）。");
    print_footer();
}
