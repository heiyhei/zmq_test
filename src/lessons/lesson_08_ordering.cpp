// ================================================================
// LESSON 08: Message Ordering — 顺序保证
// ================================================================
//
// ZMQ 在以下范围内保证消息顺序：
//
//   ✓ 同一个 PUB → 同一个 SUB：消息按发送顺序到达
//     （ZMQ 底层使用单一有序队列）
//
//   ✗ 不同 PUB → 同一个 SUB：跨源无全局顺序保证
//     （每个连接是独立的队列，合并后的顺序取决于调度）
//
//   ✗ 同一个 PUB → 不同 SUB：各 SUB 独立接收，顺序各自保证，
//     但两个 SUB 之间可能有时间差
//
// 顺序保证的基础：
//   ZMQ 使用 TCP（或其他有序传输）作为底层，保证「单连接有序」。
//   inproc 使用内部队列，天然有序。
//
// 消息帧（frames）与顺序：
//   ZMQ 的一条「消息」可以由多个「帧」组成（zmq_send SNDMORE）。
//   多帧消息是原子的——要么全部到达，要么全部不到达，不会拆散。
// ================================================================

#include <zmq.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <vector>
#include <string>
#include <cstring>
#include "common.h"

using namespace zmq_learn;
using namespace std::chrono_literals;

void lesson_08() {
    print_header(8, "Message Ordering",
        "单一 PUB→SUB 连接内消息严格有序；\n"
        "跨连接无全局顺序；多帧消息是原子投递的。");

    // ----------------------------------------------------------------
    // Step 1: 单一连接消息顺序保证
    // ----------------------------------------------------------------
    print_step(1, "单一 PUB→SUB：消息按发送顺序到达");
    {
        const int N = 1000;
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        int hwm = N * 2;
        zmq_setsockopt(pub, ZMQ_SNDHWM, &hwm, sizeof(hwm));
        zmq_setsockopt(sub, ZMQ_RCVHWM, &hwm, sizeof(hwm));
        zmq_bind(pub,    "inproc://order_single");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "SEQ_", 4);
        zmq_connect(sub, "inproc://order_single");
        std::this_thread::sleep_for(10ms);

        // 发 N 条带序列号的消息
        char buf[HEADER_LEN];
        for (int i = 0; i < N; ++i) {
            msg_build(buf, "SEQ_", i, now_us());
            zmq_send(pub, buf, HEADER_LEN, 0);
        }
        zmq_send(pub, "END_", 4, 0);

        int to = 3000;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));

        int64_t prev = -1;
        bool in_order = true;
        int64_t out_of_order_at = -1;
        int count = 0;
        char rbuf[HEADER_LEN + 4];
        while (true) {
            int n = zmq_recv(sub, rbuf, sizeof(rbuf), 0);
            if (n < 0 || (n >= 4 && memcmp(rbuf, "END_", 4) == 0)) break;
            if (n < HEADER_LEN) continue;
            int64_t seq, ts; msg_parse(rbuf, seq, ts);
            if (seq != prev + 1) {
                in_order = false;
                out_of_order_at = seq;
            }
            prev = seq; ++count;
        }

        print_check("1000 条消息严格按顺序到达",
                    in_order && count == N,
                    ("count=" + std::to_string(count) +
                     (in_order ? "" : " 乱序位置=" + std::to_string(out_of_order_at))).c_str());
        print_observe("ZMQ 使用底层 TCP 的有序传输保证消息顺序。\n"
                      "消息严格按 zmq_send() 调用顺序到达，不会重排。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 2: 多帧消息（multi-part message）的原子性
    // ----------------------------------------------------------------
    print_step(2, "多帧消息（SNDMORE）：多帧作为原子单元投递");
    {
        // ZMQ 允许一条「逻辑消息」由多个帧组成，
        // 发送时最后一帧不带 ZMQ_SNDMORE，接收时用 ZMQ_RCVMORE 检测。
        //
        // 多帧消息的原子性：
        //   • 对 SUB 来说，要么收到完整的所有帧，要么收不到
        //   • 不会只收到前几帧而漏掉后面的帧

        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);
        zmq_bind(pub,    "inproc://order_multipart");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "HEAD", 4);
        zmq_connect(sub, "inproc://order_multipart");
        std::this_thread::sleep_for(10ms);

        // 发送一条由 3 帧组成的消息
        // 帧 1（主题帧）："HEAD"，用于订阅过滤
        // 帧 2：元数据
        // 帧 3：正文
        zmq_send(pub, "HEAD",     4, ZMQ_SNDMORE);  // 帧1，还有更多
        zmq_send(pub, "meta:v1",  7, ZMQ_SNDMORE);  // 帧2，还有更多
        zmq_send(pub, "body:abc", 8, 0);             // 帧3，结束

        int to = 300;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));

        // 接收所有帧
        std::vector<std::string> frames;
        char buf[32];
        int more = 1;
        while (more) {
            int n = zmq_recv(sub, buf, sizeof(buf), 0);
            if (n < 0) break;
            frames.emplace_back(buf, n);
            size_t msize = sizeof(more);
            zmq_getsockopt(sub, ZMQ_RCVMORE, &more, &msize);
        }

        print_check("收到完整的 3 帧消息",
                    frames.size() == 3,
                    (std::to_string(frames.size()) + " 帧").c_str());
        for (size_t i = 0; i < frames.size(); ++i)
            std::cout << "      帧 " << i+1 << ": \"" << frames[i] << "\"\n";
        print_observe("多帧消息的第一帧参与订阅过滤（需包含 topic 前缀）。\n"
                      "接收时通过 ZMQ_RCVMORE getsockopt 判断是否还有后续帧。\n"
                      "帧之间是原子的——不会被其他消息插入。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 3: 多帧消息与过滤的配合
    // ----------------------------------------------------------------
    print_step(3, "多帧消息的过滤：以第一帧的内容为准");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);
        zmq_bind(pub,    "inproc://order_filter_mp");

        // 只订阅 "ALOG" 开头的消息
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "ALOG", 4);
        zmq_connect(sub, "inproc://order_filter_mp");
        std::this_thread::sleep_for(10ms);

        // 发两条多帧消息：一条匹配，一条不匹配
        zmq_send(pub, "ALOG",    4, ZMQ_SNDMORE);
        zmq_send(pub, "body1",   5, 0);

        zmq_send(pub, "BLOG",    4, ZMQ_SNDMORE);  // 不匹配
        zmq_send(pub, "body2",   5, 0);

        int to = 200;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));

        // 收消息，计算有几条完整消息
        int full_messages = 0;
        char buf[16];
        while (true) {
            int n = zmq_recv(sub, buf, sizeof(buf), 0);
            if (n < 0) break;
            ++full_messages;
            // 消费剩余帧
            int more = 1;
            while (more) {
                size_t ms = sizeof(more);
                zmq_getsockopt(sub, ZMQ_RCVMORE, &more, &ms);
                if (more) zmq_recv(sub, buf, sizeof(buf), 0);
            }
        }

        print_check("只收到 ALOG 开头的那条消息（1条）",
                    full_messages == 1,
                    (std::to_string(full_messages) + " 条完整消息").c_str());
        print_observe("过滤基于消息第一帧的内容前缀。\n"
                      "BLOG 开头的多帧消息被整体过滤掉——不会只收到一半帧。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 4: 两个 PUB 之间无全局顺序
    // ----------------------------------------------------------------
    print_step(4, "跨 PUB 无全局顺序：两个源的消息可能交错");
    {
        const int N = 50;
        void* ctx  = zmq_ctx_new();
        void* pub1 = zmq_socket(ctx, ZMQ_PUB);
        void* pub2 = zmq_socket(ctx, ZMQ_PUB);
        void* sub  = zmq_socket(ctx, ZMQ_SUB);

        int hwm = N * 4;
        for (void* s : {pub1, pub2, sub})
            zmq_setsockopt(s, ZMQ_SNDHWM, &hwm, sizeof(hwm));
        zmq_setsockopt(sub, ZMQ_RCVHWM, &hwm, sizeof(hwm));

        zmq_bind(pub1, "inproc://order_cross1");
        zmq_bind(pub2, "inproc://order_cross2");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "inproc://order_cross1");
        zmq_connect(sub, "inproc://order_cross2");
        std::this_thread::sleep_for(10ms);

        // 两个 PUB 同时发，用时间戳标记发送时刻
        char buf[HEADER_LEN];
        for (int i = 0; i < N; ++i) {
            msg_build(buf, "SRC1", i, now_us());
            zmq_send(pub1, buf, HEADER_LEN, 0);
            msg_build(buf, "SRC2", i, now_us());
            zmq_send(pub2, buf, HEADER_LEN, 0);
        }
        zmq_send(pub1, "STOP", 4, 0);

        int to = 2000;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));

        // 收集所有消息，统计两个源的交错情况
        std::vector<std::string> order_log;
        char rbuf[HEADER_LEN + 4];
        while (true) {
            int n = zmq_recv(sub, rbuf, sizeof(rbuf), 0);
            if (n < 0 || (n >= 4 && memcmp(rbuf, "STOP", 4) == 0)) break;
            if (n < HEADER_LEN) continue;
            order_log.push_back(msg_topic(rbuf));
        }

        // 统计同源连续消息的长度
        int max_run = 1, cur_run = 1;
        for (size_t i = 1; i < order_log.size(); ++i) {
            if (order_log[i] == order_log[i-1]) { ++cur_run; max_run = std::max(max_run, cur_run); }
            else cur_run = 1;
        }

        std::cout << "      收到 " << order_log.size() << " 条，前20条来源：";
        for (size_t i = 0; i < std::min((size_t)20, order_log.size()); ++i)
            std::cout << order_log[i].substr(3,1);  // 打印 1 或 2
        std::cout << "...\n";
        print_observe(("两个源的消息交错排列，同源最长连续段 = " +
                       std::to_string(max_run) + " 条。\n"
                       "这个顺序是不确定的——每次运行可能不同。\n"
                       "如需全局顺序，必须在消息层加时间戳并在应用层排序。").c_str());

        zmq_close(pub1); zmq_close(pub2); zmq_close(sub);
        zmq_ctx_destroy(ctx);
    }

    print_takeaway("单连接内严格有序；多帧消息原子投递；\n"
                   "  跨 PUB 无全局顺序，需要时在消息层加时间戳排序。");
    print_footer();
}
