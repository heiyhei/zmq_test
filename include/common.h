#pragma once
#include <string>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <iomanip>
#include <sstream>

// ================================================================
// 学习辅助工具
//
// 这个头文件提供叙述式输出函数，让每个课题的运行输出
// 本身就像一份说明文档——不只报告结果，还解释正在发生什么。
// ================================================================

namespace zmq_learn {

// ----------------------------------------------------------------
// 时间工具
// ----------------------------------------------------------------

// 返回单调时钟的微秒时间戳，用于测量延迟
int64_t now_us();

// ----------------------------------------------------------------
// 输出工具
// ----------------------------------------------------------------

// 打印课题标题和核心概念摘要
void print_header(int lesson_num, const char* title, const char* concept);

// 打印编号步骤，说明当前在做什么（"做什么"）
void print_step(int n, const char* desc);

// 打印观察/解释，说明结果背后的原因（"为什么"）
// 用缩进 "→" 表示这是对上一步的解释
void print_observe(const char* text);

// 打印验证点：PASS/FAIL + 可选细节
void print_check(const char* what, bool ok, const char* detail = "");

// 打印关键要点，用 "★" 标记，供复习时快速定位
void print_takeaway(const char* text);

// 打印课题结束分隔线
void print_footer();

// ----------------------------------------------------------------
// 性能统计
// ----------------------------------------------------------------

// 收集延迟样本，计算 min/avg/max 和吞吐量
struct Stats {
    int64_t count    = 0;
    int64_t total_us = 0;
    int64_t min_us   = INT64_MAX;
    int64_t max_us   = 0;
    int64_t dropped  = 0;

    void    record(int64_t latency_us);
    double  avg_us()  const;
    double  throughput(int64_t wall_time_us) const; // msg/sec
    void    print(const char* label) const;
};

// ----------------------------------------------------------------
// 消息格式（贯穿所有课题的通用格式）
//
// 所有课题使用相同的消息布局，便于在不同课题间对比：
//
//   ┌──────────┬──────────────┬──────────────────┬── ... ──┐
//   │ topic    │ seq (int64)  │ timestamp (int64)│ payload │
//   │ 4 bytes  │ 8 bytes      │ 8 bytes (us)     │ 可选    │
//   └──────────┴──────────────┴──────────────────┴── ... ──┘
//
// topic     : 4字节前缀，用于 ZMQ 订阅过滤
// seq       : 序列号，用于检测丢包和乱序
// timestamp : 发送时刻的微秒时间戳，用于测量端到端延迟
// ----------------------------------------------------------------

static constexpr int TOPIC_LEN  = 4;
static constexpr int SEQ_LEN    = 8;
static constexpr int TS_LEN     = 8;
static constexpr int HEADER_LEN = TOPIC_LEN + SEQ_LEN + TS_LEN;  // 20 bytes

// 构建消息到 buf（buf 至少需要 HEADER_LEN 字节）
void msg_build(char* buf, const char* topic4, int64_t seq, int64_t ts_us);

// 解析消息
void msg_parse(const char* buf, int64_t& seq, int64_t& ts_us);

// 返回消息的 topic 字符串（4字节 + '\0'）
std::string msg_topic(const char* buf);

} // namespace zmq_learn
