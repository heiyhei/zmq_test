#include <zmq.h>
#include <iostream>
#include <fstream>
#include <sstream>
#include <iomanip>
#include <string>
#include <thread>
#include <chrono>
#include <vector>
#include <atomic>
#include <algorithm>
#include <cstring>
#include <cstdint>
#include <ctime>
#include "utils.h"

using namespace zmq_test;
using namespace std::chrono_literals;

// ============================================================
// 消息格式
// ============================================================
static const int TOPIC_LEN  = 4;
static const int SEQ_LEN    = 8;
static const int TS_LEN     = 8;
static const int HEADER_LEN = TOPIC_LEN + SEQ_LEN + TS_LEN;

static void build_msg(char* buf, const char* topic, int64_t seq, int64_t ts) {
    memcpy(buf,                       topic, TOPIC_LEN);
    memcpy(buf + TOPIC_LEN,           &seq,  SEQ_LEN);
    memcpy(buf + TOPIC_LEN + SEQ_LEN, &ts,   TS_LEN);
}

static void parse_msg(const char* buf, int64_t& seq, int64_t& ts) {
    memcpy(&seq, buf + TOPIC_LEN,           SEQ_LEN);
    memcpy(&ts,  buf + TOPIC_LEN + SEQ_LEN, TS_LEN);
}

// ============================================================
// 测试结果模型 —— 报告的数据基础
//
// 每个用例不再只打印一行，而是返回一份结构化结果，
// 携带足够的信息（分类 / 耗时 / 详情 / 关键指标），
// 供 main 汇总成控制台报告与 Markdown 报告。
// ============================================================
struct Metric {
    std::string key;
    std::string value;
};

struct TestResult {
    std::string category;          // 功能 / 性能 / 异常
    std::string name;              // 用例名
    bool        passed   = false;  // 通过与否
    int64_t     duration_us = 0;   // 用例耗时（微秒）
    std::string detail;            // 一句话说明（失败原因 / 关键数字）
    std::vector<Metric> metrics;   // 附加指标（性能用例用）
};

// 计时辅助：进入即记开始时间，析构时回填 duration_us
struct ScopedTimer {
    TestResult& r;
    int64_t     t0;
    explicit ScopedTimer(TestResult& res) : r(res), t0(now_us()) {}
    ~ScopedTimer() { r.duration_us = now_us() - t0; }
};

// 实时回显（运行过程中即时反馈，最终仍以汇总/报告为准）
static void echo(const TestResult& r) {
    print_result("[" + r.category + "] " + r.name, r.passed, r.detail);
}

// 百分位（v 会被原地排序）
static int64_t percentile(std::vector<int64_t>& v, double p) {
    if (v.empty()) return 0;
    std::sort(v.begin(), v.end());
    size_t idx = static_cast<size_t>(p * (v.size() - 1) + 0.5);
    if (idx >= v.size()) idx = v.size() - 1;
    return v[idx];
}

// ============================================================
// TEST: 基本功能 — 单条消息收发
// ============================================================
TestResult test_basic_pubsub(void* ctx) {
    TestResult r{"功能", "Basic pub/sub (single message)"};
    ScopedTimer timer(r);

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
    int64_t seq = -1;
    if (ok) {
        int64_t ts;
        parse_msg(recv_buf, seq, ts);
        ok = (seq == 42);
    }
    r.passed = ok;
    r.detail = ok ? "seq=42 收发一致"
                  : ("n=" + std::to_string(n) + " seq=" + std::to_string(seq));

    zmq_close(pub);
    zmq_close(sub);
    return r;
}

// ============================================================
// TEST: 主题过滤 — 订阅者只收到匹配的 topic
// ============================================================
TestResult test_topic_filter(void* ctx) {
    TestResult r{"功能", "Topic filter (prefix match)"};
    ScopedTimer timer(r);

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
    int64_t seq = -1;
    if (n == HEADER_LEN) {
        int64_t ts;
        parse_msg(recv, seq, ts);
        ok = (seq == 2); // 第一条应是 AABB(seq=2)，XXXX 被过滤
    }
    r.passed = ok;
    r.detail = ok ? "XXXX 被过滤，仅收到 AABB(seq=2)"
                  : ("收到 seq=" + std::to_string(seq) + "（期望 2）");

    zmq_close(pub);
    zmq_close(sub);
    return r;
}

// ============================================================
// TEST: 多订阅者广播
// ============================================================
TestResult test_multi_subscriber(void* ctx) {
    TestResult r{"功能", "Multi-subscriber broadcast"};
    ScopedTimer timer(r);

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
    r.passed = ok;
    r.detail = std::to_string(received.load()) + "/" + std::to_string(N_SUBS) + " 个订阅者收到";
    r.metrics.push_back({"subscribers", std::to_string(N_SUBS)});
    r.metrics.push_back({"received",    std::to_string(received.load())});

    zmq_close(pub);
    return r;
}

// ============================================================
// TEST: 性能 — 吞吐量 & 延迟（含百分位）
// ============================================================
TestResult test_performance(void* ctx) {
    TestResult r{"性能", "Throughput & latency (10k msgs, inproc)"};
    ScopedTimer timer(r);

    const char* ep = "inproc://test_perf";
    const int   N  = 10000;

    void* pub = zmq_socket(ctx, ZMQ_PUB);
    void* sub = zmq_socket(ctx, ZMQ_SUB);
    zmq_bind(pub, ep);
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "PERF", 4);

    int hwm = N * 2; // 提高水位，避免性能测量被丢包干扰
    zmq_setsockopt(pub, ZMQ_SNDHWM, &hwm, sizeof(hwm));
    zmq_setsockopt(sub, ZMQ_RCVHWM, &hwm, sizeof(hwm));

    zmq_connect(sub, ep);
    std::this_thread::sleep_for(20ms);

    int64_t wall_start = now_us();
    std::thread pub_thread([&]() {
        char buf[HEADER_LEN];
        for (int i = 0; i < N; ++i) {
            build_msg(buf, "PERF", i, now_us());
            zmq_send(pub, buf, HEADER_LEN, 0);
        }
        // 结束哨兵：必须带订阅前缀(PERF)，否则会被 SUB 过滤掉，
        // 接收方收不到只能死等 RCVTIMEO。用 seq=-1 表示结束。
        build_msg(buf, "PERF", -1, now_us());
        zmq_send(pub, buf, HEADER_LEN, 0);
    });

    std::vector<int64_t> latencies;
    latencies.reserve(N);
    int64_t lost = 0, expected = 0, count = 0;

    int timeout = 5000;
    zmq_setsockopt(sub, ZMQ_RCVTIMEO, &timeout, sizeof(timeout));

    char recv[256];
    while (true) {
        int n = zmq_recv(sub, recv, sizeof(recv), 0);
        if (n < 0) break;              // 超时兜底
        if (n < HEADER_LEN) continue;

        int64_t seq, send_ts;
        parse_msg(recv, seq, send_ts);
        if (seq < 0) break;            // 结束哨兵
        int64_t lat = now_us() - send_ts;
        if (lat < 0) lat = 0;
        latencies.push_back(lat);
        ++count;
        if (seq != expected) lost += (seq - expected);
        expected = seq + 1;
    }
    int64_t wall_us = now_us() - wall_start;
    pub_thread.join();
    lost += (N - expected); // 末尾丢失

    int64_t mn = latencies.empty() ? 0 : *std::min_element(latencies.begin(), latencies.end());
    int64_t mx = latencies.empty() ? 0 : *std::max_element(latencies.begin(), latencies.end());
    int64_t sum = 0;
    for (int64_t v : latencies) sum += v;
    double  avg = latencies.empty() ? 0.0 : double(sum) / latencies.size();
    int64_t p50 = percentile(latencies, 0.50);
    int64_t p99 = percentile(latencies, 0.99);
    double  thr = wall_us > 0 ? count * 1e6 / wall_us : 0.0;

    bool ok = (count > N * 0.95); // 至少收到 95%
    r.passed = ok;
    std::ostringstream d;
    d << "recv=" << count << "/" << N
      << " lost=" << lost
      << " avg=" << std::fixed << std::setprecision(1) << avg << "us"
      << " p99=" << p99 << "us"
      << " thr=" << std::fixed << std::setprecision(0) << thr << " msg/s";
    r.detail = d.str();

    auto num = [](double x, int prec = 0) {
        std::ostringstream o; o << std::fixed << std::setprecision(prec) << x; return o.str();
    };
    r.metrics.push_back({"sent",            std::to_string(N)});
    r.metrics.push_back({"received",        std::to_string(count)});
    r.metrics.push_back({"lost",            std::to_string(lost)});
    r.metrics.push_back({"latency_min_us",  std::to_string(mn)});
    r.metrics.push_back({"latency_avg_us",  num(avg, 1)});
    r.metrics.push_back({"latency_p50_us",  std::to_string(p50)});
    r.metrics.push_back({"latency_p99_us",  std::to_string(p99)});
    r.metrics.push_back({"latency_max_us",  std::to_string(mx)});
    r.metrics.push_back({"throughput_msgps", num(thr)});

    zmq_close(pub);
    zmq_close(sub);
    return r;
}

// ============================================================
// TEST: 异常 — 绑定已占用端口
// ============================================================
TestResult test_bind_conflict(void* ctx) {
    TestResult r{"异常", "Bind conflict (EADDRINUSE)"};
    ScopedTimer timer(r);

    const char* ep = "tcp://127.0.0.1:15559";
    void* s1 = zmq_socket(ctx, ZMQ_PUB);
    void* s2 = zmq_socket(ctx, ZMQ_PUB);

    int r1 = zmq_bind(s1, ep);
    int r2 = zmq_bind(s2, ep); // 应失败
    bool ok = (r1 == 0 && r2 != 0 && zmq_errno() == EADDRINUSE);
    r.passed = ok;
    r.detail = ok ? "第二次 bind 返回 EADDRINUSE"
                  : ("r1=" + std::to_string(r1) + " r2=" + std::to_string(r2) +
                     " errno=" + std::to_string(zmq_errno()));

    zmq_close(s1);
    zmq_close(s2);
    return r;
}

// ============================================================
// TEST: 异常 — 连接无效端点
// ============================================================
TestResult test_invalid_endpoint(void* ctx) {
    TestResult r{"异常", "Recv timeout on dead endpoint (EAGAIN)"};
    ScopedTimer timer(r);

    void* sub = zmq_socket(ctx, ZMQ_SUB);
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
    zmq_connect(sub, "tcp://127.0.0.1:19999"); // 异步连接，connect 本身不报错
    int timeout = 200;
    zmq_setsockopt(sub, ZMQ_RCVTIMEO, &timeout, sizeof(timeout));
    char buf[64];
    int n = zmq_recv(sub, buf, sizeof(buf), 0);
    bool ok = (n < 0 && zmq_errno() == EAGAIN);
    r.passed = ok;
    r.detail = ok ? "200ms 内无数据，recv 返回 EAGAIN"
                  : ("n=" + std::to_string(n) + " errno=" + std::to_string(zmq_errno()));
    zmq_close(sub);
    return r;
}

// ============================================================
// TEST: 异常 — 对已关闭 socket 操作
// ============================================================
TestResult test_closed_socket(void* ctx) {
    TestResult r{"异常", "Send on closed socket"};
    ScopedTimer timer(r);

    void* pub = zmq_socket(ctx, ZMQ_PUB);
    zmq_close(pub);
    int n = zmq_send(pub, "x", 1, 0); // 对已关闭 socket 发送应失败
    bool ok = (n < 0);
    r.passed = ok;
    r.detail = ok ? ("发送失败 errno=" + std::to_string(zmq_errno()))
                  : "意外发送成功";
    return r;
}

// ============================================================
// TEST: 异常 — ctx terminate 中断阻塞 recv
// ============================================================
TestResult test_ctx_term() {
    TestResult r{"异常", "Recv interrupted by ctx_shutdown (ETERM)"};
    ScopedTimer timer(r);

    void* ctx2 = zmq_ctx_new();
    void* pub  = zmq_socket(ctx2, ZMQ_PUB);
    zmq_bind(pub, "tcp://127.0.0.1:15560");

    void* sub = zmq_socket(ctx2, ZMQ_SUB);
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
    zmq_connect(sub, "tcp://127.0.0.1:15560");
    std::this_thread::sleep_for(20ms);

    std::atomic<int> sub_errno{0};
    std::thread sub_t([&]() {
        char buf[64];
        int n = zmq_recv(sub, buf, sizeof(buf), 0); // 阻塞，等待被中断
        if (n < 0) sub_errno = zmq_errno();
        zmq_close(sub); // 必须在 ctx_term 返回前关闭
    });

    std::this_thread::sleep_for(50ms);
    zmq_ctx_shutdown(ctx2); // 让阻塞的 recv 返回 ETERM
    sub_t.join();

    zmq_close(pub);
    zmq_ctx_term(ctx2);

    bool ok = (sub_errno == ETERM);
    r.passed = ok;
    r.detail = ok ? "阻塞 recv 被 ctx_shutdown 唤醒并返回 ETERM"
                  : ("sub_errno=" + std::to_string(sub_errno.load()));
    return r;
}

// ============================================================
// TEST: 功能 — 消息顺序性
// ============================================================
TestResult test_message_ordering(void* ctx) {
    TestResult r{"功能", "Message ordering (500 msgs)"};
    ScopedTimer timer(r);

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
    // 结束哨兵：带订阅前缀(ORDE) + seq=-1，使 SUB 能立即收到并退出
    build_msg(buf, "ORDE", -1, now_us());
    zmq_send(pub, buf, HEADER_LEN, 0);

    int timeout = 3000;
    zmq_setsockopt(sub, ZMQ_RCVTIMEO, &timeout, sizeof(timeout));

    int64_t prev_seq = -1;
    bool in_order = true;
    int count = 0;
    char recv[256];
    while (true) {
        int n = zmq_recv(sub, recv, sizeof(recv), 0);
        if (n < 0) break;              // 超时兜底
        if (n < HEADER_LEN) continue;
        int64_t seq, ts; parse_msg(recv, seq, ts);
        if (seq < 0) break;            // 结束哨兵
        if (seq <= prev_seq) in_order = false;
        prev_seq = seq;
        ++count;
    }
    bool ok = in_order && count > 0;
    r.passed = ok;
    r.detail = "recv=" + std::to_string(count) + "/" + std::to_string(N) +
               " in_order=" + (in_order ? "yes" : "no");
    r.metrics.push_back({"sent",     std::to_string(N)});
    r.metrics.push_back({"received", std::to_string(count)});
    r.metrics.push_back({"in_order", in_order ? "true" : "false"});

    zmq_close(pub);
    zmq_close(sub);
    return r;
}

// ============================================================
// 报告生成
// ============================================================
static std::string now_timestamp() {
    std::time_t t = std::time(nullptr);
    char buf[64];
    std::strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", std::localtime(&t));
    return buf;
}

static std::string zmq_version_str() {
    int major, minor, patch;
    zmq_version(&major, &minor, &patch);
    return std::to_string(major) + "." + std::to_string(minor) + "." + std::to_string(patch);
}

// 控制台结构化汇总
static void print_console_report(const std::vector<TestResult>& results, int64_t total_us) {
    int total = (int)results.size();
    int passed = 0;
    for (const auto& r : results) if (r.passed) ++passed;

    std::cout << "\n========================================\n";
    std::cout << "   结果汇总\n";
    std::cout << "========================================\n";

    // 分类统计（按出现顺序）
    std::vector<std::string> cats;
    for (const auto& r : results)
        if (std::find(cats.begin(), cats.end(), r.category) == cats.end())
            cats.push_back(r.category);

    for (const auto& c : cats) {
        int ct = 0, cp = 0;
        for (const auto& r : results)
            if (r.category == c) { ++ct; if (r.passed) ++cp; }
        std::cout << "  " << std::left << std::setw(6) << c
                  << "  " << cp << "/" << ct << " 通过\n";
    }

    double rate = total > 0 ? 100.0 * passed / total : 0.0;
    std::cout << "----------------------------------------\n";
    std::cout << "  总计 " << total
              << "  通过 " << passed
              << "  失败 " << (total - passed)
              << "  通过率 " << std::fixed << std::setprecision(1) << rate << "%\n";
    std::cout << "  总耗时 " << std::fixed << std::setprecision(1)
              << total_us / 1000.0 << " ms\n";
    std::cout << "========================================\n";
    if (passed != total) {
        std::cout << "  失败用例:\n";
        for (const auto& r : results)
            if (!r.passed)
                std::cout << "    ✗ [" << r.category << "] " << r.name
                          << "  (" << r.detail << ")\n";
    }
}

// Markdown 报告
static bool write_markdown_report(const std::vector<TestResult>& results,
                                  int64_t total_us, const std::string& path) {
    std::ofstream f(path);
    if (!f) return false;

    int total = (int)results.size();
    int passed = 0;
    for (const auto& r : results) if (r.passed) ++passed;
    double rate = total > 0 ? 100.0 * passed / total : 0.0;

    f << "# ZMQ Pub/Sub 测试报告\n\n";
    f << "- 生成时间: " << now_timestamp() << "\n";
    f << "- ZeroMQ 版本: " << zmq_version_str() << "\n";
    f << "- 用例总数: **" << total << "**　通过: **" << passed
      << "**　失败: **" << (total - passed) << "**\n";
    f << "- 通过率: **" << std::fixed << std::setprecision(1) << rate << "%**\n";
    f << "- 总耗时: " << std::fixed << std::setprecision(1) << total_us / 1000.0 << " ms\n\n";

    // 分类汇总
    f << "## 分类汇总\n\n";
    f << "| 分类 | 通过 | 总数 |\n|---|---|---|\n";
    std::vector<std::string> cats;
    for (const auto& r : results)
        if (std::find(cats.begin(), cats.end(), r.category) == cats.end())
            cats.push_back(r.category);
    for (const auto& c : cats) {
        int ct = 0, cp = 0;
        for (const auto& r : results)
            if (r.category == c) { ++ct; if (r.passed) ++cp; }
        f << "| " << c << " | " << cp << " | " << ct << " |\n";
    }

    // 详细结果
    f << "\n## 详细结果\n\n";
    f << "| # | 分类 | 用例 | 结果 | 耗时(ms) | 说明 |\n";
    f << "|---|---|---|---|---|---|\n";
    int idx = 1;
    for (const auto& r : results) {
        f << "| " << idx++ << " | " << r.category << " | " << r.name
          << " | " << (r.passed ? "✅ PASS" : "❌ FAIL")
          << " | " << std::fixed << std::setprecision(2) << r.duration_us / 1000.0
          << " | " << r.detail << " |\n";
    }

    // 指标明细
    bool has_metrics = false;
    for (const auto& r : results) if (!r.metrics.empty()) has_metrics = true;
    if (has_metrics) {
        f << "\n## 指标明细\n\n";
        for (const auto& r : results) {
            if (r.metrics.empty()) continue;
            f << "### " << r.name << "\n\n";
            f << "| 指标 | 值 |\n|---|---|\n";
            for (const auto& m : r.metrics)
                f << "| " << m.key << " | " << m.value << " |\n";
            f << "\n";
        }
    }

    // 失败详情
    if (passed != total) {
        f << "## 失败用例\n\n";
        for (const auto& r : results)
            if (!r.passed)
                f << "- **[" << r.category << "] " << r.name << "** — " << r.detail << "\n";
        f << "\n";
    }
    return true;
}

// ============================================================
// main
// ============================================================
int main() {
    std::cout << "========================================\n";
    std::cout << "   ZMQ Pub/Sub Test Suite\n";
    std::cout << "   ZeroMQ " << zmq_version_str() << "  @ " << now_timestamp() << "\n";
    std::cout << "========================================\n\n";
    std::cout << std::flush;

    int64_t run_start = now_us();
    std::vector<TestResult> results;

    void* ctx = zmq_ctx_new();
    auto run = [&](TestResult r) { echo(r); results.push_back(std::move(r)); };

    run(test_basic_pubsub(ctx));
    run(test_topic_filter(ctx));
    run(test_multi_subscriber(ctx));
    run(test_message_ordering(ctx));
    run(test_performance(ctx));
    run(test_bind_conflict(ctx));
    run(test_invalid_endpoint(ctx));
    run(test_closed_socket(ctx));

    zmq_ctx_destroy(ctx);

    // ctx_term 测试使用独立 ctx
    run(test_ctx_term());

    int64_t total_us = now_us() - run_start;

    // 控制台汇总
    print_console_report(results, total_us);

    // Markdown 报告
    const std::string report_path = "test_report.md";
    if (write_markdown_report(results, total_us, report_path))
        std::cout << "\n[报告] 已写入 " << report_path << "\n";
    else
        std::cout << "\n[报告] 写入 " << report_path << " 失败\n";

    // 退出码：有失败则非 0，便于 CI / 脚本判断
    int failed = 0;
    for (const auto& r : results) if (!r.passed) ++failed;
    return failed == 0 ? 0 : 1;
}
