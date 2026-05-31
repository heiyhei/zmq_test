// ================================================================
// LESSON 07: High Water Mark (HWM) — 缓冲区上限与消息丢弃
// ================================================================
//
// ZMQ 的 pub/sub 是「无阻塞发布」：PUB 的 zmq_send() 永远不会
// 因为 SUB 太慢而阻塞。代价是：缓冲区满时消息被静默丢弃。
//
// HWM（High Water Mark）= 每个连接的消息缓冲区上限（条数）
//
//   PUB 侧：ZMQ_SNDHWM（发送高水位，默认 1000）
//     当 PUB 的发送队列中堆积的消息超过此值，新消息被丢弃。
//
//   SUB 侧：ZMQ_RCVHWM（接收高水位，默认 1000）
//     当 SUB 的接收队列满时，新到达的消息被丢弃。
//
// 丢弃策略（PUB/SUB 模式）：
//   • PUB：丢弃最新的消息（新来的消息进不了满的队列）
//   • 丢弃是静默的：没有 errno，没有返回值变化
//
//   ┌─────────────────────────────────────────────────────────┐
//   │ PUB 发送速度 > SUB 处理速度 → 队列积压 → 达到 HWM      │
//   │ → 新消息被丢弃（PUB 不知道，SUB 也不知道）              │
//   └─────────────────────────────────────────────────────────┘
//
// ZMQ_LINGER（滞留时间）：
//   调用 zmq_close() 时，如果还有未发送的消息，
//   LINGER 决定最多等多久再强制关闭（默认 -1 = 无限等待，坑！）
//   建议：生产代码设置 ZMQ_LINGER = 0（立即丢弃未发消息并关闭）
// ================================================================

#include <zmq.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <atomic>
#include "common.h"

using namespace zmq_learn;
using namespace std::chrono_literals;

void lesson_07() {
    print_header(7, "High Water Mark (HWM) and Message Dropping",
        "PUB 的 zmq_send() 永不阻塞——缓冲区满时静默丢弃消息。\n"
        "HWM 控制缓冲区上限。ZMQ_LINGER 控制关闭时的等待行为。");

    // ----------------------------------------------------------------
    // Step 1: 查看默认 HWM 值
    // ----------------------------------------------------------------
    print_step(1, "查看 ZMQ_SNDHWM / ZMQ_RCVHWM 默认值");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        int sndhwm = -1, rcvhwm = -1;
        size_t sz = sizeof(int);
        zmq_getsockopt(pub, ZMQ_SNDHWM, &sndhwm, &sz);
        zmq_getsockopt(sub, ZMQ_RCVHWM, &rcvhwm, &sz);
        std::cout << "      PUB ZMQ_SNDHWM = " << sndhwm << "\n";
        std::cout << "      SUB ZMQ_RCVHWM = " << rcvhwm << "\n";
        print_observe("默认 1000 条。对于低频消息（< 1000 msg/s）通常够用。\n"
                      "高吞吐场景（>10万 msg/s）SUB 处理稍慢就会触发丢弃。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 2: 复现 HWM 丢弃——极小 HWM + 慢速 SUB
    // ----------------------------------------------------------------
    print_step(2, "复现 HWM 丢弃：HWM=5，发 50 条，SUB 接收前先等待");
    {
        // 场景：PUB 快速发 50 条，SUB 没有在接收，HWM=5 → 大量丢弃
        const int TOTAL  = 50;
        const int HWM    = 5;

        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        // 设置极小的 HWM 来触发丢弃
        zmq_setsockopt(pub, ZMQ_SNDHWM, &HWM, sizeof(HWM));
        zmq_setsockopt(sub, ZMQ_RCVHWM, &HWM, sizeof(HWM));

        zmq_bind(pub,    "inproc://hwm_drop");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "inproc://hwm_drop");
        std::this_thread::sleep_for(10ms);

        // PUB 快速发 TOTAL 条（SUB 暂不接收，队列会积满）
        char buf[8] = "msg";
        for (int i = 0; i < TOTAL; ++i)
            zmq_send(pub, buf, 3, 0);

        // 现在 SUB 开始接收，看能收到多少
        int to = 200;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
        int received = 0;
        while (zmq_recv(sub, buf, sizeof(buf), 0) > 0) ++received;

        print_check("HWM=5 时，50 条消息只收到少量",
                    received < TOTAL,
                    ("发送 " + std::to_string(TOTAL) +
                     " 条，收到 " + std::to_string(received) +
                     " 条，丢弃 " + std::to_string(TOTAL - received) + " 条").c_str());
        print_observe("丢弃是静默的——PUB 的 zmq_send() 返回成功（非 -1），\n"
                      "但消息已经被悄悄扔掉了。SUB 也不会收到任何通知。\n"
                      "这是 pub/sub 「尽力而为」语义的体现。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 3: 设置足够大的 HWM 避免丢弃
    // ----------------------------------------------------------------
    print_step(3, "设置足够大的 HWM 防止丢弃");
    {
        const int TOTAL = 500;

        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        // HWM 大于发送总量，消息不会丢
        int hwm = TOTAL * 2;
        zmq_setsockopt(pub, ZMQ_SNDHWM, &hwm, sizeof(hwm));
        zmq_setsockopt(sub, ZMQ_RCVHWM, &hwm, sizeof(hwm));

        zmq_bind(pub,    "inproc://hwm_safe");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "inproc://hwm_safe");
        std::this_thread::sleep_for(10ms);

        char buf[8] = "msg";
        for (int i = 0; i < TOTAL; ++i)
            zmq_send(pub, buf, 3, 0);

        int to = 300;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
        int received = 0;
        while (zmq_recv(sub, buf, sizeof(buf), 0) > 0) ++received;

        print_check("HWM 足够大时，500 条全部收到",
                    received == TOTAL,
                    (std::to_string(received) + "/500").c_str());
        print_observe("实际工程中 HWM 的设置策略：\n"
                      "  • 批处理场景：HWM = 预期批量大小 × 2\n"
                      "  • 实时流场景：保持默认 1000，确保 SUB 处理速度 > PUB 速度\n"
                      "  • 历史回放场景：考虑使用 DEALER/ROUTER 代替 PUB/SUB");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 4: ZMQ_LINGER——close() 时未发完的消息怎么处理
    // ----------------------------------------------------------------
    print_step(4, "ZMQ_LINGER：zmq_close() 时如何处理未发完的消息");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        // 查看默认 LINGER
        int linger_default = -1;
        size_t sz = sizeof(int);
        zmq_getsockopt(pub, ZMQ_LINGER, &linger_default, &sz);
        std::cout << "      默认 ZMQ_LINGER = " << linger_default
                  << "（-1 = 无限等待，直到消息全部发出）\n";

        // 将 LINGER 设为 0：close() 立即丢弃所有未发消息
        // 这对于测试和 Ctrl+C 处理很有用，避免程序"假死"
        int linger_zero = 0;
        zmq_setsockopt(pub, ZMQ_LINGER, &linger_zero, sizeof(linger_zero));

        int linger_after;
        zmq_getsockopt(pub, ZMQ_LINGER, &linger_after, &sz);
        print_check("成功将 LINGER 设为 0",
                    linger_after == 0,
                    ("当前值 = " + std::to_string(linger_after)).c_str());

        print_observe("LINGER = -1（默认）：close() 会阻塞直到队列中所有消息发完。\n"
                      "  如果对端已断开，这会永远等待——程序「卡死」。\n"
                      "LINGER = 0：close() 立即返回，未发消息全部丢弃。\n"
                      "LINGER = N（ms）：最多等 N 毫秒，超时后丢弃剩余消息。\n\n"
                      "建议：在 zmq_close() 之前统一设置 LINGER = 0，\n"
                      "除非你明确需要确保「所有消息都已送达」（注意：pub/sub 无 ACK）。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 5: 实际的慢速 SUB 场景——丢弃与延迟的权衡
    // ----------------------------------------------------------------
    print_step(5, "实际场景：慢速 SUB 对发布者的影响");
    {
        // PUB 不会被 SUB 的速度拖累（这是 pub/sub 的核心设计）
        // 但消息会丢失。应用需要决定：
        //   可以丢  → pub/sub 是正确选择
        //   不能丢  → 考虑 PUSH/PULL 或 REQ/REP

        const int N = 100;
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        int hwm = 20;  // 故意设小
        zmq_setsockopt(pub, ZMQ_SNDHWM, &hwm, sizeof(hwm));
        zmq_setsockopt(sub, ZMQ_RCVHWM, &hwm, sizeof(hwm));
        zmq_bind(pub,    "inproc://hwm_slow");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "inproc://hwm_slow");
        std::this_thread::sleep_for(10ms);

        // 测量：PUB 发 N 条消息所用的时间（不受 SUB 影响）
        int64_t t0 = now_us();
        char buf[8] = "x";
        for (int i = 0; i < N; ++i)
            zmq_send(pub, buf, 1, 0);  // 永不阻塞
        int64_t pub_time = now_us() - t0;

        int to = 200; zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
        int received = 0;
        while (zmq_recv(sub, buf, sizeof(buf), 0) > 0) ++received;

        print_check("PUB 发送 100 条消息不被 SUB 阻塞",
                    pub_time < 10000,  // 发送应在 10ms 内完成
                    ("发送耗时 " + std::to_string(pub_time) + " us，收到 " +
                     std::to_string(received) + " 条").c_str());
        print_observe("PUB 的发送速度完全取决于自身，不受 SUB 处理速度影响。\n"
                      "这是 pub/sub「推送」语义：发布者不等待消费者。\n"
                      "如果业务需要保证不丢消息，pub/sub 不是合适的模式。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    print_takeaway("PUB 永不阻塞，HWM满时静默丢弃；默认HWM=1000；\n"
                   "  设LINGER=0避免close()卡死；pub/sub天然有损，不能用于可靠传递。");
    print_footer();
}
