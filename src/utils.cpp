#include "utils.h"
#include <iostream>
#include <iomanip>
#include <algorithm>

namespace zmq_test {

int64_t now_us() {
    using namespace std::chrono;
    return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();
}

void print_result(const std::string& test_name, bool passed, const std::string& detail) {
    std::cout << "[" << (passed ? "PASS" : "FAIL") << "] "
              << std::left << std::setw(45) << test_name;
    if (!detail.empty())
        std::cout << " | " << detail;
    std::cout << "\n";
}

void Stats::record(int64_t latency_us) {
    ++count;
    total_latency_us += latency_us;
    min_latency_us = std::min(min_latency_us, latency_us);
    max_latency_us = std::max(max_latency_us, latency_us);
}

double Stats::avg_latency_us() const {
    return count > 0 ? static_cast<double>(total_latency_us) / count : 0.0;
}

void Stats::print(const std::string& label) const {
    std::cout << "\n--- " << label << " ---\n"
              << "  Received : " << count << "\n"
              << "  Lost     : " << lost << "\n"
              << "  Avg(us)  : " << std::fixed << std::setprecision(1) << avg_latency_us() << "\n"
              << "  Min(us)  : " << (min_latency_us == INT64_MAX ? 0 : min_latency_us) << "\n"
              << "  Max(us)  : " << max_latency_us << "\n";
}

} // namespace zmq_test
