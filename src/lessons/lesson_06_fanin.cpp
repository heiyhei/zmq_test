// ================================================================
// LESSON 06: Fan-in — 多个发布者，一个订阅者
// ================================================================
//
// Fan-in（扇入）：多个 PUB 的消息汇入同一个 SUB。
//
//   ┌──────────┐
//   │ PUB A    │──────────┐
//   └──────────┘          ↓
//   ┌──────────┐     ┌──────────┐
//   │ PUB B    │────>│ SUB      │
//   └──────────┘     └──────────┘
//   ┌──────────┐          ↑
//   │ PUB C    │──────────┘
//   └──────────┘
//
// 实现方式：SUB 对每个 PUB 端点调用一次 zmq_connect()。
//
// 重要性质：
//   • 来自不同 PUB 的消息在 SUB 的接收队列里交错排列
//   • 同一个 PUB 发出的消息，到达 SUB 的顺序保持不变
//   • 不同 PUB 之间没有全局顺序保证
//   • SUB 的过滤规则对所有 PUB 同样有效
//
// 典型场景：
//   • 多个传感器节点 → 一个数据收集器
//   • 多个服务实例 → 一个日志聚合器
//   • 分布式系统中的事件汇总
// ================================================================

#include <zmq.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <atomic>
#include <vector>
#include <string>
#include <cstring>
#include "common.h"

using namespace zmq_learn;
using namespace std::chrono_literals;

void lesson_06() {
    print_header(6, "Fan-in: Multiple Publishers, One Subscriber",
        "一个 SUB 连接多个 PUB，消息从各源汇聚。\n"
        "同一 PUB 内消息有序，跨 PUB 无全局顺序。");

    // ----------------------------------------------------------------
    // Step 1: 基础扇入——2 个 PUB，1 个 SUB
    // ----------------------------------------------------------------
    print_step(1, "2 个 PUB → 1 个 SUB，SUB connect 两次");
    {
        void* ctx  = zmq_ctx_new();
        void* pub1 = zmq_socket(ctx, ZMQ_PUB);
        void* pub2 = zmq_socket(ctx, ZMQ_PUB);
        void* sub  = zmq_socket(ctx, ZMQ_SUB);

        zmq_bind(pub1, "inproc://fanin_src1");
        zmq_bind(pub2, "inproc://fanin_src2");

        // SUB 对每个 PUB 调用一次 zmq_connect
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "inproc://fanin_src1");
        zmq_connect(sub, "inproc://fanin_src2");
        std::this_thread::sleep_for(10ms);

        zmq_send(pub1, "SRC1-msg-1", 10, 0);
        zmq_send(pub2, "SRC2-msg-1", 10, 0);
        zmq_send(pub1, "SRC1-msg-2", 10, 0);

        int to = 300;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
        std::vector<std::string> received;
        char buf[32];
        int n;
        while ((n = zmq_recv(sub, buf, sizeof(buf), 0)) > 0)
            received.emplace_back(buf, n);

        print_check("收到来自两个 PUB 的全部 3 条消息",
                    received.size() == 3,
                    (std::to_string(received.size()) + " 条").c_str());
        std::cout << "      收到的消息（可能交错）：\n";
        for (auto& m : received)
            std::cout << "        \"" << m << "\"\n";
        print_observe("消息顺序取决于到达时间，不同 PUB 之间无全局顺序。\n"
                      "如果需要全局排序，需要在消息中嵌入时间戳或全局序列号。");

        zmq_close(pub1); zmq_close(pub2); zmq_close(sub);
        zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 2: 过滤在扇入中的作用——SUB 的订阅对所有 PUB 有效
    // ----------------------------------------------------------------
    print_step(2, "订阅过滤对所有 PUB 源统一有效");
    {
        void* ctx  = zmq_ctx_new();
        void* pubA = zmq_socket(ctx, ZMQ_PUB);
        void* pubB = zmq_socket(ctx, ZMQ_PUB);
        void* sub  = zmq_socket(ctx, ZMQ_SUB);

        zmq_bind(pubA, "inproc://fanin_filterA");
        zmq_bind(pubB, "inproc://fanin_filterB");

        // 只订阅 "TEMP" 前缀，对两个 PUB 都生效
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "TEMP", 4);
        zmq_connect(sub, "inproc://fanin_filterA");
        zmq_connect(sub, "inproc://fanin_filterB");
        std::this_thread::sleep_for(10ms);

        zmq_send(pubA, "TEMP sensor_A=25.3", 18, 0);  // ✓
        zmq_send(pubA, "HUMI sensor_A=60%",  17, 0);  // ✗
        zmq_send(pubB, "TEMP sensor_B=24.1", 18, 0);  // ✓
        zmq_send(pubB, "PRES sensor_B=1013", 18, 0);  // ✗

        int to = 200;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
        int count = 0;
        char buf[32];
        while (zmq_recv(sub, buf, sizeof(buf), 0) > 0) ++count;

        print_check("只收到 2 条 TEMP 消息（来自两个不同 PUB）",
                    count == 2,
                    (std::to_string(count) + " 条").c_str());
        print_observe("SUB 的一个订阅规则同时作用于所有 connect 的 PUB。\n"
                      "不需要为每个 PUB 设置单独的过滤器。");

        zmq_close(pubA); zmq_close(pubB); zmq_close(sub);
        zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 3: 各源内部消息顺序保证
    // ----------------------------------------------------------------
    print_step(3, "同一 PUB 发出的消息，到达 SUB 的顺序不变");
    {
        const int N = 100;

        void* ctx  = zmq_ctx_new();
        void* pub1 = zmq_socket(ctx, ZMQ_PUB);
        void* pub2 = zmq_socket(ctx, ZMQ_PUB);
        void* sub  = zmq_socket(ctx, ZMQ_SUB);

        int hwm = N * 4;
        zmq_setsockopt(pub1, ZMQ_SNDHWM, &hwm, sizeof(hwm));
        zmq_setsockopt(pub2, ZMQ_SNDHWM, &hwm, sizeof(hwm));
        zmq_setsockopt(sub,  ZMQ_RCVHWM, &hwm, sizeof(hwm));

        zmq_bind(pub1, "inproc://fanin_order1");
        zmq_bind(pub2, "inproc://fanin_order2");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "inproc://fanin_order1");
        zmq_connect(sub, "inproc://fanin_order2");
        std::this_thread::sleep_for(10ms);

        // 交替发送，两个源各发 N 条带序列号的消息
        char buf[HEADER_LEN];
        for (int i = 0; i < N; ++i) {
            msg_build(buf, "SRC1", i, now_us());
            zmq_send(pub1, buf, HEADER_LEN, 0);
            msg_build(buf, "SRC2", i, now_us());
            zmq_send(pub2, buf, HEADER_LEN, 0);
        }
        zmq_send(pub1, "END_", 4, 0);

        int to = 2000;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));

        // 分别追踪每个 PUB 的序列号
        int64_t last1 = -1, last2 = -1;
        bool order1_ok = true, order2_ok = true;
        int cnt1 = 0, cnt2 = 0;
        char rbuf[HEADER_LEN + 4];
        while (true) {
            int n = zmq_recv(sub, rbuf, sizeof(rbuf), 0);
            if (n < 0 || (n >= 4 && memcmp(rbuf, "END_", 4) == 0)) break;
            if (n < HEADER_LEN) continue;
            std::string topic = msg_topic(rbuf);
            int64_t seq, ts; msg_parse(rbuf, seq, ts);
            if (topic == "SRC1") {
                if (seq <= last1) order1_ok = false;
                last1 = seq; ++cnt1;
            } else if (topic == "SRC2") {
                if (seq <= last2) order2_ok = false;
                last2 = seq; ++cnt2;
            }
        }

        print_check("SRC1 内部消息有序",
                    order1_ok, (std::to_string(cnt1) + " 条").c_str());
        print_check("SRC2 内部消息有序",
                    order2_ok, (std::to_string(cnt2) + " 条").c_str());
        print_observe("每个 PUB→SUB 通道是独立的有序流。\n"
                      "两个源的消息到达顺序可能交错，但各源内部不乱序。\n"
                      "这类似于 TCP：同一连接内有序，不同连接之间无序。");

        zmq_close(pub1); zmq_close(pub2); zmq_close(sub);
        zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 4: 动态扇入——新 PUB 随时加入
    // ----------------------------------------------------------------
    print_step(4, "动态扇入：新 PUB connect 到已运行的 SUB");
    {
        void* ctx  = zmq_ctx_new();
        void* sub  = zmq_socket(ctx, ZMQ_SUB);

        // SUB 先 bind（反向模式——它是稳定的聚合点）
        // 使用 inproc 演示（tcp 下原理完全相同）
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_bind(sub, "inproc://fanin_dynamic");

        int to = 300;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));

        // PUB1 接入
        void* pub1 = zmq_socket(ctx, ZMQ_PUB);
        zmq_connect(pub1, "inproc://fanin_dynamic");
        std::this_thread::sleep_for(10ms);
        zmq_send(pub1, "from pub1", 9, 0);
        char b[32]; int n1 = zmq_recv(sub, b, sizeof(b), 0);

        // PUB2 动态接入（系统运行中新增数据源）
        void* pub2 = zmq_socket(ctx, ZMQ_PUB);
        zmq_connect(pub2, "inproc://fanin_dynamic");
        std::this_thread::sleep_for(10ms);
        zmq_send(pub2, "from pub2", 9, 0);
        int n2 = zmq_recv(sub, b, sizeof(b), 0);

        std::cout << "      PUB1 消息: " << (n1 > 0 ? "收到 ✓" : "未收到（见说明）") << "\n";
        std::cout << "      PUB2 消息: " << (n2 > 0 ? "收到 ✓" : "未收到（见说明）") << "\n";
        print_observe("反向模式（SUB bind，PUB connect）允许数据源动态加入，\n"
                      "无需重启 SUB，适合「日志聚合」「监控汇总」场景。\n"
                      "注意：ZMQ PUB/SUB 的订阅过滤信息由 SUB 发送给 PUB，\n"
                      "在某些场景下反向模式的订阅传播时序比正向模式慢，\n"
                      "实际部署时建议使用 XPUB/XSUB 代理获得更可靠的行为。");

        zmq_close(pub1); zmq_close(pub2); zmq_close(sub);
        zmq_ctx_destroy(ctx);
    }

    print_takeaway("SUB 多次 connect 即可实现扇入；\n"
                   "  同源消息有序，跨源无全局顺序；\n"
                   "  SUB bind 模式支持数据源动态加入。");
    print_footer();
}
