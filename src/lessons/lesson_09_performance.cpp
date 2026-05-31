// ================================================================
// LESSON 09: Performance — 吞吐量与延迟
// ================================================================
//
// ZMQ 的性能特征（参考数量级，实际值取决于硬件和负载）：
//
//   传输协议     延迟（单程）    吞吐量
//   ─────────    ────────────    ────────────────────
//   inproc       < 1 us          > 10M msg/s（共享内存）
//   tcp loopback 10~100 us       1~5M msg/s
//   tcp 局域网   100~500 us      数百 K msg/s
//
// 影响性能的关键因素：
//   1. 消息大小：小消息（< 256B）吞吐量高；大消息受带宽限制
//   2. HWM：太小导致丢包；太大占用内存
//   3. I/O 线程数：默认 1 个，高吞吐 tcp 场景可增加
//   4. 订阅者数量：每个 SUB 都要收一份，PUB 侧有复制开销
//
// 测量方式：
//   • 延迟：记录发送时间戳嵌入消息，接收时计算差值
//   • 吞吐量：记录发送 N 条消息的总时间，除以 N
// ================================================================

#include <zmq.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <iomanip>
#include <cstring>
#include <vector>
#include "common.h"

using namespace zmq_learn;
using namespace std::chrono_literals;

// 通用吞吐/延迟测试：在给定端点上发 N 条消息并测量
static Stats run_benchmark(void* ctx,
                            const char* pub_ep,
                            const char* sub_ep,
                            int n_msgs,
                            bool same_thread = true) {
    void* pub = zmq_socket(ctx, ZMQ_PUB);
    void* sub = zmq_socket(ctx, ZMQ_SUB);

    int hwm = n_msgs * 2;
    zmq_setsockopt(pub, ZMQ_SNDHWM, &hwm, sizeof(hwm));
    zmq_setsockopt(sub, ZMQ_RCVHWM, &hwm, sizeof(hwm));

    zmq_bind(pub, pub_ep);
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "BM__", 4);
    zmq_connect(sub, sub_ep);
    std::this_thread::sleep_for(50ms);

    Stats stats;

    if (same_thread) {
        // 发布线程
        std::thread pub_t([&]() {
            char buf[HEADER_LEN];
            for (int i = 0; i < n_msgs; ++i) {
                msg_build(buf, "BM__", i, now_us());
                zmq_send(pub, buf, HEADER_LEN, 0);
            }
            zmq_send(pub, "STOP", 4, 0);
        });

        // 接收（主线程）
        int to = 5000;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
        char buf[HEADER_LEN + 4];
        while (true) {
            int n = zmq_recv(sub, buf, sizeof(buf), 0);
            if (n < 0 || (n >= 4 && memcmp(buf, "STOP", 4) == 0)) break;
            if (n < HEADER_LEN) continue;
            int64_t seq, ts; msg_parse(buf, seq, ts);
            int64_t lat = now_us() - ts;
            if (lat > 0) stats.record(lat);
        }
        pub_t.join();
    }

    zmq_close(pub); zmq_close(sub);
    return stats;
}

void lesson_09() {
    print_header(9, "Performance: Throughput and Latency",
        "测量 inproc 与 tcp loopback 的延迟和吞吐量差异。\n"
        "了解哪些因素影响性能，以及如何优化。");

    // ----------------------------------------------------------------
    // Step 1: inproc 延迟基准
    // ----------------------------------------------------------------
    print_step(1, "inproc 延迟：进程内，无网络栈开销");
    {
        const int N = 5000;
        void* ctx = zmq_ctx_new();

        Stats s = run_benchmark(ctx,
                                "inproc://perf_inproc",
                                "inproc://perf_inproc",
                                N);
        s.print("inproc (5000 msgs)");
        print_observe(("inproc 不经过网络栈，消息在线程间通过内存队列传递。\n"
                       "平均延迟通常 < 10 us，包含了打印和调度开销。\n"
                       "实际 avg = " + std::to_string((int)s.avg_us()) + " us").c_str());

        zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 2: TCP loopback 延迟基准
    // ----------------------------------------------------------------
    print_step(2, "TCP loopback 延迟：本机 TCP，经过完整网络栈");
    {
        const int N = 2000;
        void* ctx = zmq_ctx_new();

        Stats s = run_benchmark(ctx,
                                "tcp://127.0.0.1:15609",
                                "tcp://127.0.0.1:15609",
                                N);
        s.print("tcp loopback (2000 msgs)");
        print_observe("TCP loopback 要经过完整的网络栈（内核 TCP 协议栈），\n"
                      "通常比 inproc 慢 10~100 倍。\n"
                      "但对于大多数应用场景（< 10万 msg/s）完全够用。");

        zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 3: 吞吐量——每秒能发多少条消息
    // ----------------------------------------------------------------
    print_step(3, "吞吐量：批量发送 1 万条，测量总耗时");
    {
        const int N = 10000;
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        int hwm = N * 2;
        zmq_setsockopt(pub, ZMQ_SNDHWM, &hwm, sizeof(hwm));
        zmq_setsockopt(sub, ZMQ_RCVHWM, &hwm, sizeof(hwm));
        zmq_bind(pub,    "inproc://perf_thru");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "DATA", 4);
        zmq_connect(sub, "inproc://perf_thru");
        std::this_thread::sleep_for(20ms);

        int64_t t_send_start = now_us();
        char buf[HEADER_LEN];
        for (int i = 0; i < N; ++i) {
            msg_build(buf, "DATA", i, 0);
            zmq_send(pub, buf, HEADER_LEN, 0);
        }
        zmq_send(pub, "STOP", 4, 0);
        int64_t t_send_end = now_us();

        // 接收并计时
        int64_t t_recv_start = now_us();
        int to = 3000;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
        int received = 0;
        while (true) {
            int n = zmq_recv(sub, buf, sizeof(buf), 0);
            if (n < 0 || (n >= 4 && memcmp(buf, "STOP", 4) == 0)) break;
            if (n >= HEADER_LEN) ++received;
        }
        int64_t t_recv_end = now_us();

        double send_rate = N * 1e6 / (t_send_end - t_send_start);
        double recv_rate = received * 1e6 / (t_recv_end - t_recv_start);

        std::cout << std::fixed << std::setprecision(0);
        std::cout << "      发送速率: " << send_rate / 1000 << " K msg/s"
                  << "  (耗时 " << (t_send_end - t_send_start) / 1000 << " ms)\n";
        std::cout << "      接收速率: " << recv_rate / 1000 << " K msg/s"
                  << "  (收到 " << received << "/" << N << " 条)\n";
        print_observe("发送速率 >> 接收速率 是正常的：PUB 只是把消息塞进队列，\n"
                      "真正的 I/O 由后台线程完成。接收速率更接近实际网络/队列吞吐。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 4: 消息大小对吞吐的影响
    // ----------------------------------------------------------------
    print_step(4, "消息大小的影响：小消息高 msg/s，大消息高 bytes/s");
    {
        auto bench_size = [](int msg_size, int n_msgs) -> double {
            void* ctx = zmq_ctx_new();
            void* pub = zmq_socket(ctx, ZMQ_PUB);
            void* sub = zmq_socket(ctx, ZMQ_SUB);
            int hwm = n_msgs * 2;
            zmq_setsockopt(pub, ZMQ_SNDHWM, &hwm, sizeof(hwm));
            zmq_setsockopt(sub, ZMQ_RCVHWM, &hwm, sizeof(hwm));

            char ep[64]; snprintf(ep, sizeof(ep), "inproc://sz%d", msg_size);
            zmq_bind(pub, ep);
            zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
            zmq_connect(sub, ep);
            std::this_thread::sleep_for(10ms);

            std::vector<char> buf(msg_size, 'x');
            int64_t t0 = now_us();
            for (int i = 0; i < n_msgs; ++i)
                zmq_send(pub, buf.data(), msg_size, 0);
            zmq_send(pub, "S", 1, 0);  // sentinel

            int to = 3000; zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
            int received = 0;
            while (zmq_recv(sub, buf.data(), buf.size(), 0) > 1) ++received;
            int64_t elapsed = now_us() - t0;

            zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
            return received * 1e6 / elapsed;  // msg/s
        };

        struct { int size; int n; } cases[] = {
            {20,   5000},
            {256,  3000},
            {4096, 1000},
        };
        for (auto& c : cases) {
            double rate = bench_size(c.size, c.n);
            std::cout << "      " << std::setw(5) << c.size << " bytes/msg: "
                      << std::setw(7) << std::fixed << std::setprecision(0)
                      << rate / 1000 << " K msg/s"
                      << "  = " << std::setprecision(1)
                      << rate * c.size / 1e6 << " MB/s\n";
        }
        print_observe("小消息（< 256B）受到每条消息固定开销的限制（msg/s 高，MB/s 低）。\n"
                      "大消息（4KB+）受带宽限制（MB/s 趋于稳定，msg/s 下降）。\n"
                      "实际优化：批量合并小消息，或用多帧消息减少调用次数。");
    }

    // ----------------------------------------------------------------
    // Step 5: I/O 线程数对 TCP 吞吐的影响
    // ----------------------------------------------------------------
    print_step(5, "I/O 线程数：高 TCP 吞吐场景可增加到 2~4");
    {
        void* ctx = zmq_ctx_new();
        int io_threads = 1;
        zmq_ctx_set(ctx, ZMQ_IO_THREADS, io_threads);
        std::cout << "      当前 I/O 线程数 = " << zmq_ctx_get(ctx, ZMQ_IO_THREADS) << "\n";
        print_observe("默认 1 个 I/O 线程对于大多数应用足够。\n"
                      "当 TCP 吞吐达到瓶颈（通常 > 100 万 msg/s）时，\n"
                      "可以在 zmq_ctx_new() 之后立即调用：\n"
                      "  zmq_ctx_set(ctx, ZMQ_IO_THREADS, 4);\n"
                      "注意：必须在创建任何 socket 之前设置。");
        zmq_ctx_destroy(ctx);
    }

    print_takeaway("inproc < 10us；tcp loopback ~10~100us；\n"
                   "  吞吐受消息大小和 HWM 影响；多 I/O 线程用于高吞吐 TCP。");
    print_footer();
}
