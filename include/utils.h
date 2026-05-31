#pragma once
#include <string>
#include <chrono>
#include <cstdint>

namespace zmq_test {

// 高精度时间戳（微秒）
int64_t now_us();

// 格式化打印测试结果
void print_result(const std::string& test_name, bool passed, const std::string& detail = "");

// 统计结构
struct Stats {
    int64_t count = 0;
    int64_t total_latency_us = 0;
    int64_t min_latency_us = INT64_MAX;
    int64_t max_latency_us = 0;
    int64_t lost = 0;

    void record(int64_t latency_us);
    double avg_latency_us() const;
    void print(const std::string& label) const;
};

} // namespace zmq_test
