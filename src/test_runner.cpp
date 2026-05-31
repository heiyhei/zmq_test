#include <zmq.h>
#include <iostream>
#include <string>
#include <thread>
#include <chrono>
#include <vector>
#include <atomic>
#include <cstring>
#include <cstdint>
#include <cassert>
#include "utils.h"

using namespace zmq_test;
using namespace std::chrono_literals;

// ============================================================
// 辅助：内嵌 publisher/subscriber，用于进程内测试
// ============================================================

static const int TOPIC_LEN  = 4;
static const int SEQ_LEN    = 8;
static const int TS_LEN     = 8;
static const int HEADER_LEN = TOPIC_LEN + SEQ_LEN + TS_LEN;

struct MsgHeader {
    char    topic[TOPIC_LEN];
    int64_t seq;
    int64_t timestamp_us;
};

static void build_msg(char* buf, const char* topic, int64_t seq, int64_t ts) {
    memcpy(buf,                             topic, TOPIC_LEN);
    memcpy(buf + TOPIC_LEN,                 &seq,  SEQ_LEN);
    memcpy(buf + TOPIC_LEN + SEQ_LEN,       &ts,   TS_LEN);
}

static void parse_msg(const char* buf, int64_t& seq, int64_t& ts) {
    memcpy(&seq, buf + TOPIC_LEN,           SEQ_LEN);
    memcpy(&ts,  buf + TOPIC_LEN + SEQ_LEN, TS_LEN);
}

// ============================================================
// TEST 1: 基本功能 — 单条消息收发
// ============================================================
void test_basic_pubsub(void* ctx) {
    const char* ep = "inproc://test_basic";
    void* pub = zmq_socket(ctx, ZMQ_PUB);
    void* sub = zmq_socket(ctx, ZMQ_SUB);
    zmq_bind(pub, ep);
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "DATA", 4);
    zmq_connect(sub, ep);
    std::this_thread::sleep_for(10ms);

    char send_buf[HEADER_LEN];
    build_msg(send_buf, "DATA", 42, now_us());
    zmq_send(pub, send_buf, HEADER_LEN, 0);

    int timeout = 500;
    zmq_setsockopt(sub, ZMQ_RCVTIMEO, &timeout, sizeof(timeout));

    char recv_buf[HEADER_LEN];
    int n = zmq_recv(sub, recv_buf, sizeof(recv_buf), 0);
    bool ok = (n == HEADER_LEN);
    if (ok) {
        int64_t seq, ts;
        parse_msg(recv_buf, seq, ts);
        ok = (seq == 42);
    }
    print_result("Basic pub/sub (single message)", ok);

    zmq_close(pub);
    zmq_close(sub);
}

// ============================================================
// TEST 2: 主题过滤 — 订阅者只收到匹配的 topic
// ============================================================
void test_topic_filter(void* ctx) {
    const char* ep = "inproc://test_filter";
    void* pub = zmq_socket(ctx, ZMQ_PUB);
    void* sub = zmq_socket(ctx, ZMQ_SUB);
    zmq_bind(pub, ep);
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "AABB", 4); // 只订阅 AABB
    zmq_connect(sub, ep);
    std::this_thread::sleep_for(10ms);

    char buf[HEADER_LEN];
    build_msg(buf, "XXXX", 1, now_us());
    zmq_send(pub, buf, HEADER_LEN, 0); // 不应收到
    build_msg(buf, "AABB", 2, now_us());
    zmq_send(pub, buf, HEADER_LEN, 0); // 应收到

    int timeout = 300;
    zmq_setsockopt(sub, ZMQ_RCVTIMEO, &timeout, sizeof(timeout));

    char recv[HEADER_LEN];
    int n = zmq_recv(sub, recv, sizeof(recv), 0);
    bool ok = false;
    if (n == HEADER_LEN) {
        int64_t seq, ts;
        parse_msg(recv, seq, ts);
        ok = (seq == 2); // 收到的是 seq=2（AABB）
    }
    print_result("Topic filter (only subscribed topic)", ok);

    zmq_close(pub);
    zmq_close(sub);
}

// ============================================================
// TEST 3: 多订阅者广播
// ============================================================
void test_multi_subscriber(void* ctx) {
    const char* ep = "inproc://test_multi";
    void* pub = zmq_socket(ctx, ZMQ_PUB);
    zmq_bind(pub, ep);

    const int N_SUBS = 3;
    void* subs[N_SUBS];
    std::atomic<int> received{0};

    for (int i = 0; i < N_SUBS; ++i) {
        subs[i] = zmq_socket(ctx, ZMQ_SUB);
        zmq_setsockopt(subs[i], ZMQ_SUBSCRIBE, "BROD", 4);
        zmq_connect(subs[i], ep);
    }
    std::this_thread::sleep_for(20ms);

    char buf[HEADER_LEN];
    build_msg(buf, "BROD", 99, now_us());
    zmq_send(pub, buf, HEADER_LEN, 0);

    int timeout = 400;
    for (int i = 0; i < N_SUBS; ++i) {
        zmq_setsockopt(subs[i], ZMQ_RCVTIMEO, &timeout, sizeof(timeout));
        char recv[HEADER_LEN];
        int n = zmq_recv(subs[i], recv, sizeof(recv), 0);
        if (n == HEADER_LEN) {
            int64_t seq, ts; parse_msg(recv, seq, ts);
            if (seq == 99) ++received;
        }
        zmq_close(subs[i]);
    }
    bool ok = (received == N_SUBS);
    print_result("Multi-subscriber broadcast",
                 ok, std::to_string(received.load()) + "/" + std::to_string(N_SUBS) + " received");
    zmq_close(pub);
}

// ============================================================
// TEST 4: 性能测试 — 吞吐量 & 延迟
// ============================================================
void test_performance(void* ctx) {
    const char* ep = "inproc://test_perf";
    const int   N  = 10000;

    void* pub = zmq_socket(ctx, ZMQ_PUB);
    void* sub = zmq_socket(ctx, ZMQ_SUB);
    zmq_bind(pub, ep);
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "PERF", 4);

    // 设置高水位，避免消息丢失
    int hwm = N * 2;
    zmq_setsockopt(pub, ZMQ_SNDHWM, &hwm, sizeof(hwm));
    zmq_setsockopt(sub, ZMQ_RCVHWM, &hwm, sizeof(hwm));

    zmq_connect(sub, ep);
    std::this_thread::sleep_for(20ms);

    // 发布端线程
    std::thread pub_thread([&]() {
        char buf[HEADER_LEN];
        for (int i = 0; i < N; ++i) {
            build_msg(buf, "PERF", i, now_us());
            zmq_send(pub, buf, HEADER_LEN, 0);
        }
        // 结束标志
        zmq_send(pub, "END_", 4, 0);
    });

    Stats stats;
    int timeout = 5000;
    zmq_setsockopt(sub, ZMQ_RCVTIMEO, &timeout, sizeof(timeout));
    int64_t expected = 0;

    char recv[256];
    while (true) {
        int n = zmq_recv(sub, recv, sizeof(recv), 0);
        if (n < 0 || (n >= 4 && memcmp(recv, "END_", 4) == 0)) break;
        if (n < HEADER_LEN) continue;

        int64_t seq, send_ts;
        parse_msg(recv, seq, send_ts);
        int64_t lat = now_us() - send_ts;
        if (lat < 0) lat = 0;
        stats.record(lat);
        if (seq != expected) stats.lost += (seq - expected);
        expected = seq + 1;
    }
    pub_thread.join();
    stats.lost += (N - expected); // 末尾丢失

    bool ok = (stats.count > N * 0.95); // 至少收到 95%
    print_result("Performance (10k msgs, inproc)",
                 ok,
                 "recv=" + std::to_string(stats.count) +
                 " avg=" + std::to_string((int)stats.avg_latency_us()) + "us" +
                 " lost=" + std::to_string(stats.lost));

    zmq_close(pub);
    zmq_close(sub);
}

// ============================================================
// TEST 5: 异常处理 — 绑定已占用端口
// ============================================================
void test_bind_conflict(void* ctx) {
    const char* ep = "tcp://127.0.0.1:15559";
    void* s1 = zmq_socket(ctx, ZMQ_PUB);
    void* s2 = zmq_socket(ctx, ZMQ_PUB);

    int r1 = zmq_bind(s1, ep);
    int r2 = zmq_bind(s2, ep); // 应失败
    bool ok = (r1 == 0 && r2 != 0 && zmq_errno() == EADDRINUSE);
    print_result("Exception: bind conflict (EADDRINUSE)", ok,
                 ok ? "" : "errno=" + std::to_string(zmq_errno()));

    zmq_close(s1);
    zmq_close(s2);
}

// ============================================================
// TEST 6: 异常处理 — 连接无效端点
// ============================================================
void test_invalid_endpoint(void* ctx) {
    void* sub = zmq_socket(ctx, ZMQ_SUB);
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
    // connect 本身不报错（ZMQ 异步连接），recv 超时才体现
    int r = zmq_connect(sub, "tcp://127.0.0.1:19999");
    int timeout = 200;
    zmq_setsockopt(sub, ZMQ_RCVTIMEO, &timeout, sizeof(timeout));
    char buf[64];
    int n = zmq_recv(sub, buf, sizeof(buf), 0);
    bool ok = (n < 0 && zmq_errno() == EAGAIN);
    print_result("Exception: recv timeout on dead endpoint", ok,
                 ok ? "" : "n=" + std::to_string(n) + " errno=" + std::to_string(zmq_errno()));
    zmq_close(sub);
}

// ============================================================
// TEST 7: 异常处理 — 对已关闭 socket 操作
// ============================================================
void test_closed_socket(void* ctx) {
    void* pub = zmq_socket(ctx, ZMQ_PUB);
    zmq_close(pub);
    // 对已关闭 socket 发送，应返回 ENOTSUP 或 ETERM/ENOTSOCK
    int n = zmq_send(pub, "x", 1, 0);
    bool ok = (n < 0); // 只要失败即可
    print_result("Exception: send on closed socket", ok,
                 ok ? "errno=" + std::to_string(zmq_errno()) : "unexpectedly succeeded");
}

// ============================================================
// TEST 8: 异常处理 — ctx terminate 后 socket 操作
// ============================================================
void test_ctx_term() {
    void* ctx2 = zmq_ctx_new();
    void* pub  = zmq_socket(ctx2, ZMQ_PUB);
    zmq_bind(pub, "tcp://127.0.0.1:15560");

    void* sub = zmq_socket(ctx2, ZMQ_SUB);
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
    zmq_connect(sub, "tcp://127.0.0.1:15560");
    std::this_thread::sleep_for(20ms);

    std::atomic<int> sub_errno{0};
    // sub 线程：阻塞 recv，收到 ETERM 后关闭 socket
    std::thread sub_t([&]() {
        char buf[64];
        int n = zmq_recv(sub, buf, sizeof(buf), 0);
        if (n < 0) sub_errno = zmq_errno();
        zmq_close(sub); // 必须在 ctx_term 返回前关闭
    });

    // 先用 zmq_ctx_shutdown 中断所有阻塞操作
    std::this_thread::sleep_for(50ms);
    zmq_ctx_shutdown(ctx2); // 让 sub 的 recv 返回 ETERM
    sub_t.join();

    // 关闭 pub 后再 term
    zmq_close(pub);
    zmq_ctx_term(ctx2);

    bool ok = (sub_errno == ETERM);
    print_result("Exception: recv interrupted by ctx_term (ETERM)", ok,
                 ok ? "" : "sub_errno=" + std::to_string(sub_errno.load()));
}

// ============================================================
// TEST 9: 消息顺序性
// ============================================================
void test_message_ordering(void* ctx) {
    const char* ep = "inproc://test_order";
    const int N = 500;

    void* pub = zmq_socket(ctx, ZMQ_PUB);
    void* sub = zmq_socket(ctx, ZMQ_SUB);
    int hwm = N * 2;
    zmq_setsockopt(pub, ZMQ_SNDHWM, &hwm, sizeof(hwm));
    zmq_setsockopt(sub, ZMQ_RCVHWM, &hwm, sizeof(hwm));
    zmq_bind(pub, ep);
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "ORDE", 4);
    zmq_connect(sub, ep);
    std::this_thread::sleep_for(10ms);

    char buf[HEADER_LEN];
    for (int i = 0; i < N; ++i) {
        build_msg(buf, "ORDE", i, now_us());
        zmq_send(pub, buf, HEADER_LEN, 0);
    }
    zmq_send(pub, "END_", 4, 0);

    int timeout = 3000;
    zmq_setsockopt(sub, ZMQ_RCVTIMEO, &timeout, sizeof(timeout));

    int64_t prev_seq = -1;
    bool in_order = true;
    int count = 0;
    char recv[256];
    while (true) {
        int n = zmq_recv(sub, recv, sizeof(recv), 0);
        if (n < 0 || (n >= 4 && memcmp(recv, "END_", 4) == 0)) break;
        if (n < HEADER_LEN) continue;
        int64_t seq, ts; parse_msg(recv, seq, ts);
        if (seq <= prev_seq) in_order = false;
        prev_seq = seq;
        ++count;
    }
    bool ok = in_order && count > 0;
    print_result("Message ordering (500 msgs)",
                 ok, "recv=" + std::to_string(count) + " in_order=" + (in_order ? "yes" : "no"));

    zmq_close(pub);
    zmq_close(sub);
}

// ============================================================
// main
// ============================================================
int main() {
    std::cout << "========================================\n";
    std::cout << "   ZMQ Pub/Sub Test Suite\n";
    std::cout << "========================================\n\n";
    std::cout << std::flush;

    void* ctx = zmq_ctx_new();

    test_basic_pubsub(ctx);
    test_topic_filter(ctx);
    test_multi_subscriber(ctx);
    test_performance(ctx);
    test_bind_conflict(ctx);
    test_invalid_endpoint(ctx);
    test_closed_socket(ctx);
    test_message_ordering(ctx);

    zmq_ctx_destroy(ctx);

    // ctx_term 测试用独立 ctx
    test_ctx_term();

    std::cout << "\n========================================\n";
    std::cout << "   All tests completed.\n";
    std::cout << "========================================\n";
    return 0;
}
