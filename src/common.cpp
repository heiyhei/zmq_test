#include "common.h"
#include <algorithm>
#include <cstring>

namespace zmq_learn {

// ----------------------------------------------------------------
// 时间
// ----------------------------------------------------------------

int64_t now_us() {
    using namespace std::chrono;
    return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
}

// ----------------------------------------------------------------
// 输出
// ----------------------------------------------------------------

void print_header(int lesson_num, const char* title, const char* concept) {
    std::cout << "\n";
    std::cout << "╔══════════════════════════════════════════════════════════╗\n";
    std::cout << "║  Lesson " << std::setw(2) << lesson_num << ": " << std::left << std::setw(50) << title << "║\n";
    std::cout << "╚══════════════════════════════════════════════════════════╝\n";
    // 将 concept 按行打印（每行加前缀）
    std::istringstream ss(concept);
    std::string line;
    while (std::getline(ss, line))
        std::cout << "  " << line << "\n";
    std::cout << "\n";
}

void print_step(int n, const char* desc) {
    std::cout << "  [" << n << "] " << desc << "\n";
}

void print_observe(const char* text) {
    std::istringstream ss(text);
    std::string line;
    bool first = true;
    while (std::getline(ss, line)) {
        if (first) { std::cout << "      → " << line << "\n"; first = false; }
        else         std::cout << "        " << line << "\n";
    }
}

void print_check(const char* what, bool ok, const char* detail) {
    std::cout << "      " << (ok ? "✓ PASS" : "✗ FAIL") << "  " << what;
    if (detail && detail[0]) std::cout << "  (" << detail << ")";
    std::cout << "\n";
}

void print_takeaway(const char* text) {
    std::cout << "\n  ★ " << text << "\n";
}

void print_footer() {
    std::cout << "\n  ─────────────────────────────────────────────────────\n";
}

// ----------------------------------------------------------------
// 统计
// ----------------------------------------------------------------

void Stats::record(int64_t latency_us) {
    ++count;
    total_us += latency_us;
    min_us = std::min(min_us, latency_us);
    max_us = std::max(max_us, latency_us);
}

double Stats::avg_us() const {
    return count > 0 ? static_cast<double>(total_us) / count : 0.0;
}

double Stats::throughput(int64_t wall_time_us) const {
    return wall_time_us > 0 ? count * 1e6 / wall_time_us : 0.0;
}

void Stats::print(const char* label) const {
    std::cout << "      " << label << ":\n"
              << "        count    = " << count   << "  dropped = " << dropped << "\n"
              << "        avg(us)  = " << std::fixed << std::setprecision(1) << avg_us()  << "\n"
              << "        min(us)  = " << (min_us == INT64_MAX ? 0 : min_us) << "\n"
              << "        max(us)  = " << max_us  << "\n";
}

// ----------------------------------------------------------------
// 消息格式
// ----------------------------------------------------------------

void msg_build(char* buf, const char* topic4, int64_t seq, int64_t ts_us) {
    memcpy(buf,                              topic4,  TOPIC_LEN);
    memcpy(buf + TOPIC_LEN,                  &seq,    SEQ_LEN);
    memcpy(buf + TOPIC_LEN + SEQ_LEN,        &ts_us,  TS_LEN);
}

void msg_parse(const char* buf, int64_t& seq, int64_t& ts_us) {
    memcpy(&seq,    buf + TOPIC_LEN,           SEQ_LEN);
    memcpy(&ts_us,  buf + TOPIC_LEN + SEQ_LEN, TS_LEN);
}

std::string msg_topic(const char* buf) {
    return std::string(buf, TOPIC_LEN);
}

} // namespace zmq_learn
