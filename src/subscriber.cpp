#include <zmq.h>
#include <iostream>
#include <string>
#include <cstring>
#include <cstdint>
#include "utils.h"

static const int TOPIC_LEN  = 4;
static const int SEQ_LEN    = 8;
static const int TS_LEN     = 8;
static const int HEADER_LEN = TOPIC_LEN + SEQ_LEN + TS_LEN;

int main(int argc, char* argv[]) {
    const char* endpoint = argc > 1 ? argv[1] : "tcp://127.0.0.1:5555";
    const char* topic    = argc > 2 ? argv[2] : "TEST";

    void* ctx = zmq_ctx_new();
    void* sub = zmq_socket(ctx, ZMQ_SUB);

    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, topic, TOPIC_LEN);
    zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "END_", 4);

    if (zmq_connect(sub, endpoint) != 0) {
        std::cerr << "Connect failed: " << zmq_strerror(zmq_errno()) << "\n";
        zmq_close(sub);
        zmq_ctx_destroy(ctx);
        return 1;
    }

    std::cout << "Subscriber connected to " << endpoint
              << ", topic=" << topic << "\n";

    zmq_test::Stats stats;
    int64_t expected_seq = 0;

    char buf[256];
    while (true) {
        int n = zmq_recv(sub, buf, sizeof(buf), 0);
        if (n < 0) {
            std::cerr << "recv error: " << zmq_strerror(zmq_errno()) << "\n";
            break;
        }

        if (n >= 4 && memcmp(buf, "END_", 4) == 0)
            break;

        if (n < HEADER_LEN) continue;

        int64_t seq, send_ts;
        memcpy(&seq,     buf + TOPIC_LEN,          SEQ_LEN);
        memcpy(&send_ts, buf + TOPIC_LEN + SEQ_LEN, TS_LEN);

        int64_t latency = zmq_test::now_us() - send_ts;
        stats.record(latency);

        if (seq != expected_seq)
            stats.lost += (seq - expected_seq);
        expected_seq = seq + 1;
    }

    stats.print("Subscriber Results");
    zmq_close(sub);
    zmq_ctx_destroy(ctx);
    return 0;
}
