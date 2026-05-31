#include <zmq.h>
#include <iostream>
#include <string>
#include <thread>
#include <chrono>
#include <cstring>
#include <cstdint>
#include "utils.h"

// 消息格式: [topic(4)] [seq(8)] [timestamp_us(8)] [payload...]
static const int TOPIC_LEN   = 4;
static const int SEQ_LEN     = 8;
static const int TS_LEN      = 8;
static const int HEADER_LEN  = TOPIC_LEN + SEQ_LEN + TS_LEN;

int main(int argc, char* argv[]) {
    const char* endpoint  = argc > 1 ? argv[1] : "tcp://127.0.0.1:5555";
    int         msg_count = argc > 2 ? std::stoi(argv[2]) : 1000;
    int         interval_us = argc > 3 ? std::stoi(argv[3]) : 1000; // 默认1ms
    const char* topic     = argc > 4 ? argv[4] : "TEST";

    void* ctx = zmq_ctx_new();
    void* pub = zmq_socket(ctx, ZMQ_PUB);

    if (zmq_bind(pub, endpoint) != 0) {
        std::cerr << "Bind failed: " << zmq_strerror(zmq_errno()) << "\n";
        zmq_close(pub);
        zmq_ctx_destroy(ctx);
        return 1;
    }

    std::cout << "Publisher bound to " << endpoint
              << ", sending " << msg_count << " messages\n";

    // 等待订阅者连接
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    char buf[256];
    for (int i = 0; i < msg_count; ++i) {
        int64_t ts  = zmq_test::now_us();
        int64_t seq = i;

        // 构建消息: topic + seq + timestamp
        memcpy(buf,                    topic,  TOPIC_LEN);
        memcpy(buf + TOPIC_LEN,        &seq,   SEQ_LEN);
        memcpy(buf + TOPIC_LEN+SEQ_LEN, &ts,   TS_LEN);

        zmq_send(pub, buf, HEADER_LEN, 0);

        if (interval_us > 0)
            std::this_thread::sleep_for(std::chrono::microseconds(interval_us));
    }

    // 发送结束标志
    const char* end_msg = "END_";
    zmq_send(pub, end_msg, 4, 0);

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    zmq_close(pub);
    zmq_ctx_destroy(ctx);
    std::cout << "Publisher done.\n";
    return 0;
}
