// ================================================================
// LESSON 03: Subscription 订阅机制
// ================================================================
//
// ZMQ 的 pub/sub 过滤机制基于「消息前缀匹配」，而不是通配符或正则。
//
// 过滤规则：
//   消息以哪个订阅的前缀开头，就会被投递给该订阅者。
//
//   订阅 "TRADE"  → 匹配 "TRADE.AAPL"，"TRADE_USD"，"TRADE" 本身
//                   不匹配 "trade.aapl"（区分大小写），"QUOT.AAPL"
//
//   订阅 ""       → 匹配所有消息（空前缀 = 万能匹配）
//
// 多个订阅是 OR 关系：
//   同一个 SUB socket 上调用多次 ZMQ_SUBSCRIBE，只要消息匹配
//   任意一个订阅，就会被投递。
//
// 过滤位置（ZMQ 4.0+ 的重要优化）：
//   过滤发生在 PUB 端，而不是 SUB 端。
//   PUB socket 维护一个订阅表，只把匹配的消息发给对应的 SUB。
//   对于大量 SUB 只订阅小部分数据的场景，这大幅减少网络流量。
//
//   SUB 在 connect/subscribe 时会向 PUB 发送一条控制消息，
//   告知 PUB 自己订阅了哪些前缀。这个过程对应用层透明。
//
// ZMQ_UNSUBSCRIBE：
//   与 ZMQ_SUBSCRIBE 对应，用于取消某个前缀订阅。
// ================================================================

#include <zmq.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <vector>
#include <string>
#include "common.h"

using namespace zmq_learn;
using namespace std::chrono_literals;

// 辅助：从 sub 收取所有待处理消息，返回收到的消息列表
static std::vector<std::string> drain(void* sub, int timeout_ms = 100) {
    int to = timeout_ms;
    zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
    std::vector<std::string> msgs;
    char buf[64];
    int n;
    while ((n = zmq_recv(sub, buf, sizeof(buf) - 1, 0)) > 0) {
        buf[n] = '\0';
        msgs.emplace_back(buf, n);
    }
    return msgs;
}

void lesson_03() {
    print_header(3, "Subscription and Topic Filtering",
        "订阅基于「消息前缀」匹配；空订阅接收一切；\n"
        "多个订阅是 OR 关系；过滤在 PUB 端执行（ZMQ 4+）。");

    // ----------------------------------------------------------------
    // Step 1: 空订阅 "" 接收所有消息
    // ----------------------------------------------------------------
    print_step(1, "订阅 \"\"（空字符串）= 接收所有消息");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);
        zmq_bind(pub, "inproc://sub_all");

        // 空字符串订阅：接收所有，不做任何过滤
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "inproc://sub_all");
        std::this_thread::sleep_for(10ms);

        // 发送三条不同前缀的消息
        zmq_send(pub, "TRADE.AAPL price=150", 20, 0);
        zmq_send(pub, "QUOTE.MSFT bid=300",   18, 0);
        zmq_send(pub, "NEWS breaking",        13, 0);

        auto msgs = drain(sub);
        print_check("3 条不同主题的消息全部收到", msgs.size() == 3,
                    (std::to_string(msgs.size()) + " 条").c_str());
        print_observe("空订阅是最宽泛的，不推荐在高吞吐场景使用——\n"
                      "所有消息都要传输和处理，即使大部分用不上。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 2: 前缀过滤
    // ----------------------------------------------------------------
    print_step(2, "前缀过滤：订阅 \"TRADE\" 只收以 \"TRADE\" 开头的消息");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);
        zmq_bind(pub, "inproc://sub_prefix");

        // 只订阅 "TRADE" 前缀
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "TRADE", 5);
        zmq_connect(sub, "inproc://sub_prefix");
        std::this_thread::sleep_for(10ms);

        // 发送各种消息
        zmq_send(pub, "TRADE.AAPL",  10, 0);  // ✓ 匹配
        zmq_send(pub, "TRADE.GOOG",  10, 0);  // ✓ 匹配
        zmq_send(pub, "TRADEABLE",   9,  0);  // ✓ 匹配（TRADE 是前缀）
        zmq_send(pub, "QUOTE.MSFT",  10, 0);  // ✗ 不匹配
        zmq_send(pub, "trade.AAPL",  10, 0);  // ✗ 不匹配（区分大小写）
        zmq_send(pub, "NEWS update", 11, 0);  // ✗ 不匹配

        auto msgs = drain(sub);
        print_check("只收到 3 条 TRADE 消息（另外 3 条被过滤）",
                    msgs.size() == 3,
                    (std::to_string(msgs.size()) + " 条").c_str());

        std::cout << "      收到的消息：\n";
        for (auto& m : msgs)
            std::cout << "        \"" << m << "\"\n";

        print_observe("前缀匹配是字节级比较，区分大小写。\n"
                      "\"TRADEABLE\" 也匹配，因为 \"TRADE\" 是它的前缀。\n"
                      "如果要区分 \"TRADE\" 和 \"TRADEABLE\"，可以用分隔符，\n"
                      "例如订阅 \"TRADE.\" 而不是 \"TRADE\"。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 3: 多个订阅（OR 关系）
    // ----------------------------------------------------------------
    print_step(3, "多个订阅是 OR 关系：消息匹配任一订阅即可投递");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);
        zmq_bind(pub, "inproc://sub_multi");

        // 同一个 sub 订阅多个主题
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "TRADE", 5);
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "QUOTE", 5);
        // NEWS 没有订阅
        zmq_connect(sub, "inproc://sub_multi");
        std::this_thread::sleep_for(10ms);

        zmq_send(pub, "TRADE.AAPL", 10, 0);  // ✓
        zmq_send(pub, "QUOTE.MSFT", 10, 0);  // ✓
        zmq_send(pub, "QUOTE.GOOG", 10, 0);  // ✓
        zmq_send(pub, "NEWS flash",  9, 0);  // ✗

        auto msgs = drain(sub);
        print_check("收到 3 条（TRADE + QUOTE），NEWS 被过滤",
                    msgs.size() == 3,
                    (std::to_string(msgs.size()) + " 条").c_str());
        print_observe("每次调用 ZMQ_SUBSCRIBE 都会增加一个订阅，\n"
                      "它们之间是 OR 关系：满足任一即投递。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 4: ZMQ_UNSUBSCRIBE 取消订阅
    // ----------------------------------------------------------------
    print_step(4, "ZMQ_UNSUBSCRIBE — 运行时动态取消订阅");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);
        zmq_bind(pub, "inproc://sub_unsub");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "TRADE", 5);
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "QUOTE", 5);
        zmq_connect(sub, "inproc://sub_unsub");
        std::this_thread::sleep_for(10ms);

        // 先验证两个订阅都有效
        zmq_send(pub, "TRADE.A", 7, 0);
        zmq_send(pub, "QUOTE.B", 7, 0);
        auto msgs1 = drain(sub);

        // 取消 QUOTE 订阅
        zmq_setsockopt(sub, ZMQ_UNSUBSCRIBE, "QUOTE", 5);
        std::this_thread::sleep_for(5ms);  // 等待取消订阅消息传到 PUB

        // 再发一轮
        zmq_send(pub, "TRADE.A", 7, 0);  // ✓ 还在订阅
        zmq_send(pub, "QUOTE.B", 7, 0);  // ✗ 已取消
        auto msgs2 = drain(sub);

        print_check("取消 QUOTE 后，只收到 TRADE 消息",
                    msgs2.size() == 1,
                    ("取消前: " + std::to_string(msgs1.size()) +
                     " 条，取消后: " + std::to_string(msgs2.size()) + " 条").c_str());
        print_observe("ZMQ_UNSUBSCRIBE 通知 PUB 停止转发该前缀。\n"
                      "取消操作有一个很小的传播延迟（如上面的 sleep 5ms），\n"
                      "在极端高频场景下取消后可能还收到少量「漏网之鱼」。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 5: 不同订阅者订阅不同主题（独立过滤）
    // ----------------------------------------------------------------
    print_step(5, "不同 SUB 订阅不同主题，各自独立过滤");
    {
        void* ctx = zmq_ctx_new();
        void* pub      = zmq_socket(ctx, ZMQ_PUB);
        void* sub_trade = zmq_socket(ctx, ZMQ_SUB);
        void* sub_quote = zmq_socket(ctx, ZMQ_SUB);
        void* sub_all   = zmq_socket(ctx, ZMQ_SUB);

        zmq_bind(pub, "inproc://sub_indep");

        zmq_setsockopt(sub_trade, ZMQ_SUBSCRIBE, "TRADE", 5);
        zmq_setsockopt(sub_quote, ZMQ_SUBSCRIBE, "QUOTE", 5);
        zmq_setsockopt(sub_all,   ZMQ_SUBSCRIBE, "",      0);  // 全部

        zmq_connect(sub_trade, "inproc://sub_indep");
        zmq_connect(sub_quote, "inproc://sub_indep");
        zmq_connect(sub_all,   "inproc://sub_indep");
        std::this_thread::sleep_for(10ms);

        // 发 4 条消息
        zmq_send(pub, "TRADE.AAPL", 10, 0);
        zmq_send(pub, "TRADE.GOOG", 10, 0);
        zmq_send(pub, "QUOTE.MSFT", 10, 0);
        zmq_send(pub, "NEWS flash",  9, 0);

        auto t = drain(sub_trade);
        auto q = drain(sub_quote);
        auto a = drain(sub_all);

        print_check("TRADE  订阅者收到 2 条", t.size() == 2, (std::to_string(t.size()) + "条").c_str());
        print_check("QUOTE  订阅者收到 1 条", q.size() == 1, (std::to_string(q.size()) + "条").c_str());
        print_check("全量   订阅者收到 4 条", a.size() == 4, (std::to_string(a.size()) + "条").c_str());
        print_observe("PUB 为每个 SUB 维护独立的订阅表，精准路由。\n"
                      "三个 SUB 同时连接，同一条消息 PUB 各发一份副本。");

        zmq_close(pub); zmq_close(sub_trade);
        zmq_close(sub_quote); zmq_close(sub_all);
        zmq_ctx_destroy(ctx);
    }

    print_takeaway("前缀匹配、区分大小写；\"\"=万能；多订阅是OR；\n"
                   "  过滤在PUB端执行，高吞吐场景用精确前缀节省带宽。");
    print_footer();
}
