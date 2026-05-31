// ================================================================
// LESSON 11: Error Handling — 错误码与异常处理
// ================================================================
//
// ZMQ API 的错误处理规范：
//   • 几乎所有函数在失败时返回 -1（或 NULL）
//   • 具体错误码通过 zmq_errno() 获取（线程局部变量）
//   • zmq_strerror(errno) 返回人类可读的描述
//
// Pub/Sub 场景中最常见的错误码：
//
//   EAGAIN (11)    : 非阻塞操作无数据可读，或立即 send 队列已满
//                   → 重试或改用阻塞模式
//
//   ETERM (156)    : ctx 已被 shutdown，socket 不可再用
//                   → 调用 zmq_close()，退出线程
//
//   EADDRINUSE (98): bind 的地址已被占用
//                   → 换端口，或等待旧进程退出
//
//   ENOTSUP (95)   : socket 类型不支持该操作
//                   → 检查是否用 PUB 调用了 recv，或用 SUB 调用了 send
//
//   EINVAL (22)    : 参数无效（如 endpoint 格式错误，option 值非法）
//                   → 检查参数
//
//   EFSM           : socket 状态机错误（如 REQ/REP 顺序违反）
//                   → 检查调用顺序
// ================================================================

#include <zmq.h>
#include <iostream>
#include <thread>
#include <chrono>
#include "common.h"

using namespace zmq_learn;
using namespace std::chrono_literals;

void lesson_11() {
    print_header(11, "Error Handling",
        "ZMQ 函数失败返回 -1，用 zmq_errno() 获取错误码。\n"
        "了解常见错误码是快速定位问题的关键。");

    // ----------------------------------------------------------------
    // Step 1: EAGAIN — 非阻塞模式下没有消息
    // ----------------------------------------------------------------
    print_step(1, "EAGAIN：非阻塞 recv 没有消息可读");
    {
        void* ctx = zmq_ctx_new();
        void* sub = zmq_socket(ctx, ZMQ_SUB);
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "tcp://127.0.0.1:19998");  // 没有 PUB 在监听

        // ZMQ_DONTWAIT = 非阻塞模式
        char buf[16];
        int rc = zmq_recv(sub, buf, sizeof(buf), ZMQ_DONTWAIT);
        int err = zmq_errno();

        print_check("非阻塞 recv 无消息时返回 EAGAIN",
                    rc == -1 && err == EAGAIN,
                    ("rc=" + std::to_string(rc) +
                     " errno=" + std::to_string(err) +
                     " (" + zmq_strerror(err) + ")").c_str());

        // 等效方式：设置 ZMQ_RCVTIMEO
        int timeout_ms = 50;
        zmq_setsockopt(sub, ZMQ_RCVTIMEO, &timeout_ms, sizeof(timeout_ms));
        rc = zmq_recv(sub, buf, sizeof(buf), 0);
        err = zmq_errno();
        print_check("RCVTIMEO 超时也返回 EAGAIN",
                    rc == -1 && err == EAGAIN,
                    ("rc=" + std::to_string(rc) +
                     " errno=" + std::to_string(err) + ")").c_str());
        print_observe("EAGAIN 意味着「现在没有，稍后重试」。\n"
                      "正确的处理：\n"
                      "  if (zmq_recv(..., ZMQ_DONTWAIT) < 0) {\n"
                      "      if (zmq_errno() == EAGAIN) { /* 继续下一次循环 */ }\n"
                      "      else { /* 真正的错误 */ }\n"
                      "  }");

        zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 2: EADDRINUSE — 端口被占用
    // ----------------------------------------------------------------
    print_step(2, "EADDRINUSE：两个 socket 绑定同一地址");
    {
        void* ctx = zmq_ctx_new();
        void* pub1 = zmq_socket(ctx, ZMQ_PUB);
        void* pub2 = zmq_socket(ctx, ZMQ_PUB);

        int rc1 = zmq_bind(pub1, "tcp://127.0.0.1:15611");
        int rc2 = zmq_bind(pub2, "tcp://127.0.0.1:15611");  // 应失败
        int err2 = zmq_errno();

        print_check("第一个 bind 成功", rc1 == 0);
        print_check("第二个 bind 同一端口失败，返回 EADDRINUSE",
                    rc2 == -1 && err2 == EADDRINUSE,
                    ("errno=" + std::to_string(err2) +
                     " (" + zmq_strerror(err2) + ")").c_str());
        print_observe("EADDRINUSE 的常见原因：\n"
                      "  1. 上一次运行的进程没有完全退出（TIME_WAIT 状态）\n"
                      "  2. 多个线程/进程同时绑定同一端口\n"
                      "处理方式：换用其他端口，或使用 SO_REUSEADDR（ZMQ 默认开启）。");

        zmq_close(pub1); zmq_close(pub2); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 3: ENOTSUP — 操作不支持（类型约束）
    // ----------------------------------------------------------------
    print_step(3, "ENOTSUP：对 PUB socket 调用 recv，对 SUB socket 调用 send");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        // PUB 调用 recv
        char buf[8];
        int rc1 = zmq_recv(pub, buf, sizeof(buf), ZMQ_DONTWAIT);
        int err1 = zmq_errno();

        // SUB 调用 send
        int rc2 = zmq_send(sub, "x", 1, ZMQ_DONTWAIT);
        int err2 = zmq_errno();

        print_check("PUB 调用 recv 返回 ENOTSUP",
                    rc1 == -1 && err1 == ENOTSUP,
                    zmq_strerror(err1));
        print_check("SUB 调用 send 返回 ENOTSUP",
                    rc2 == -1 && err2 == ENOTSUP,
                    zmq_strerror(err2));
        print_observe("ENOTSUP 是 ZMQ 的类型系统在运行时的体现。\n"
                      "每种 socket 类型都有严格的操作约束，违反即报错。");

        zmq_close(pub); zmq_close(sub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 4: EINVAL — 参数无效
    // ----------------------------------------------------------------
    print_step(4, "EINVAL：无效的 endpoint 格式，或错误的 setsockopt 参数");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);

        // 格式错误的 endpoint
        int rc1 = zmq_bind(pub, "not_a_valid_endpoint");
        int err1 = zmq_errno();

        // 错误的 option 值：HWM 不能为负数
        int invalid_hwm = -999;
        int rc2 = zmq_setsockopt(pub, ZMQ_SNDHWM, &invalid_hwm, sizeof(invalid_hwm));
        int err2 = zmq_errno();

        print_check("无效 endpoint 返回 EINVAL",
                    rc1 == -1 && (err1 == EINVAL || err1 == EPROTONOSUPPORT),
                    ("errno=" + std::to_string(err1) + " (" + zmq_strerror(err1) + ")").c_str());
        // HWM 行为因版本而异，只展示结果
        std::cout << "      setsockopt(-999 HWM): rc=" << rc2
                  << " errno=" << err2 << " (" << zmq_strerror(err2) << ")\n";

        zmq_close(pub); zmq_ctx_destroy(ctx);
    }

    // ----------------------------------------------------------------
    // Step 5: ETERM — ctx shutdown 后的操作
    // ----------------------------------------------------------------
    print_step(5, "ETERM：ctx_shutdown() 后所有阻塞操作立即返回此错误");
    {
        void* ctx = zmq_ctx_new();
        void* sub = zmq_socket(ctx, ZMQ_SUB);
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "tcp://127.0.0.1:19997");

        int eterm_errno = 0;
        std::thread t([&]() {
            char buf[8];
            int rc = zmq_recv(sub, buf, sizeof(buf), 0);  // 阻塞
            if (rc < 0) eterm_errno = zmq_errno();
            zmq_close(sub);
        });

        std::this_thread::sleep_for(30ms);
        zmq_ctx_shutdown(ctx);
        t.join();
        zmq_ctx_term(ctx);

        print_check("阻塞的 recv() 在 ctx_shutdown() 后返回 ETERM",
                    eterm_errno == ETERM,
                    ("errno=" + std::to_string(eterm_errno) +
                     " (" + zmq_strerror(eterm_errno) + ")").c_str());
        print_observe("ETERM 是「有序关闭」的信号。\n"
                      "收到 ETERM 的线程应该：\n"
                      "  1. 停止发送/接收\n"
                      "  2. zmq_close(socket)\n"
                      "  3. 退出线程\n"
                      "不应该：忽略 ETERM 继续操作同一个 socket（会 crash）。");
    }

    // ----------------------------------------------------------------
    // Step 6: zmq_strerror — 统一的错误消息格式化
    // ----------------------------------------------------------------
    print_step(6, "zmq_strerror()：将错误码转为可读字符串");
    {
        // 展示常见错误码的可读描述
        int errors[] = { EAGAIN, ETERM, EADDRINUSE, ENOTSUP, EINVAL };
        const char* names[] = { "EAGAIN", "ETERM", "EADDRINUSE", "ENOTSUP", "EINVAL" };
        for (int i = 0; i < 5; ++i) {
            std::cout << "      " << std::left << std::setw(12) << names[i]
                      << " (" << std::setw(4) << errors[i] << ") "
                      << zmq_strerror(errors[i]) << "\n";
        }
        print_observe("建议的错误处理模板：\n"
                      "  int rc = zmq_xxx(...);\n"
                      "  if (rc < 0) {\n"
                      "      int e = zmq_errno();\n"
                      "      if (e == ETERM) { /* 退出 */ }\n"
                      "      else if (e == EAGAIN) { /* 重试 */ }\n"
                      "      else {\n"
                      "          fprintf(stderr, \"zmq error: %s\\n\", zmq_strerror(e));\n"
                      "          // 处理或 abort\n"
                      "      }\n"
                      "  }");
    }

    print_takeaway("返回-1→zmq_errno()→zmq_strerror()；\n"
                   "  EAGAIN=无数据；ETERM=ctx关闭；EADDRINUSE=端口冲突；ENOTSUP=类型违规。");
    print_footer();
}
