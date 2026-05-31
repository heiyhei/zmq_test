// ================================================================
// LESSON 10: Clean Shutdown — 正确的关闭顺序
// ================================================================
//
// ZMQ 的关闭有严格的顺序要求，违反顺序会导致：
//   • zmq_ctx_destroy() 永久阻塞（最常见的"程序卡死"）
//   • 后台线程泄漏
//   • 消息丢失（最后几条未发完的消息）
//
// 正确的关闭顺序：
//
//   场景 A：没有阻塞中的 recv/send
//   ────────────────────────────────
//   1. zmq_close(每个 socket)
//   2. zmq_ctx_destroy(ctx)       ← 等所有 socket 关闭后才返回
//
//   场景 B：有线程在 zmq_recv()/zmq_send() 上阻塞
//   ────────────────────────────────────────────
//   1. zmq_ctx_shutdown(ctx)      ← 标记 ctx 为"关闭中"，中断所有阻塞操作
//                                    被中断的 recv/send 返回 -1，errno = ETERM
//   2. 等待所有线程处理 ETERM 并调用 zmq_close()
//   3. zmq_ctx_term(ctx)          ← 等所有 socket 关闭后释放 ctx
//
// 注意事项：
//   • zmq_ctx_destroy() = zmq_ctx_shutdown() + zmq_ctx_term()
//   • 只有在没有阻塞操作时，直接 zmq_ctx_destroy() 才安全
//   • 收到 ETERM 的线程必须立即 zmq_close()，不能再用该 socket
//   • ZMQ_LINGER 影响 close() 时的等待行为（见 Lesson 07）
// ================================================================

#include <zmq.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <atomic>
#include "common.h"

using namespace zmq_learn;
using namespace std::chrono_literals;

void lesson_10() {
    print_header(10, "Clean Shutdown",
        "关闭顺序错误会导致 ctx_destroy() 永久阻塞。\n"
        "有阻塞线程时必须先 ctx_shutdown()，再 ctx_term()。");

    // ----------------------------------------------------------------
    // Step 1: 正确的简单关闭（无阻塞线程）
    // ----------------------------------------------------------------
    print_step(1, "正确的简单关闭：先关所有 socket，再销毁 ctx");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        zmq_bind(pub,    "inproc://shutdown_simple");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "inproc://shutdown_simple");
        std::this_thread::sleep_for(10ms);

        zmq_send(pub, "last message", 12, 0);
        char buf[32];
        int to = 200; zmq_setsockopt(sub, ZMQ_RCVTIMEO, &to, sizeof(to));
        zmq_recv(sub, buf, sizeof(buf), 0);

        // ① 先关 socket（顺序无关，但要全部关掉）
        zmq_close(pub);
        zmq_close(sub);
        // ② 再销毁 ctx（此时无 socket 挂着，立即返回）
        zmq_ctx_destroy(ctx);

        print_check("简单关闭正确完成（无阻塞）", true);
        print_observe("zmq_ctx_destroy() 在所有 socket 都已关闭时立即返回。\n"
                      "如果还有未关闭的 socket，它会一直等待——程序「卡死」。");
    }

    // ----------------------------------------------------------------
    // Step 2: 演示错误关闭——ctx_destroy 前有未关闭的 socket
    // ----------------------------------------------------------------
    print_step(2, "演示错误：ctx_destroy() 时仍有未关闭的 socket（带超时检测）");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);

        // 故意不关 pub，直接用带超时的方式检测阻塞
        // （真实代码这里会永远挂起，我们用另一个线程来超时退出）
        std::atomic<bool> ctx_destroy_returned{false};
        std::thread destroy_thread([&]() {
            zmq_ctx_destroy(ctx);   // 会阻塞——因为 pub 还没关
            ctx_destroy_returned = true;
        });

        std::this_thread::sleep_for(200ms);
        bool did_block = !ctx_destroy_returned.load();

        if (did_block) {
            // 补救：关掉 socket 让 destroy 返回
            zmq_close(pub);
        }
        destroy_thread.join();

        print_check("未关 socket 时 ctx_destroy() 确实阻塞了",
                    did_block, "阻塞 200ms 后手动关闭 socket 才解除");
        print_observe("这就是程序「卡死」的常见原因：\n"
                      "  • 某个 socket 忘记 close\n"
                      "  • 某个线程拿着 socket 在 recv() 上阻塞，没有处理退出信号\n"
                      "  • 异常路径（catch 块）里没有 close\n"
                      "解决方案：用 ctx_shutdown() 中断阻塞，再 ctx_term()。");
    }

    // ----------------------------------------------------------------
    // Step 3: 正确的有阻塞线程关闭——ctx_shutdown + ctx_term
    // ----------------------------------------------------------------
    print_step(3, "有阻塞线程的正确关闭：ctx_shutdown() → close() → ctx_term()");
    {
        void* ctx = zmq_ctx_new();
        void* pub = zmq_socket(ctx, ZMQ_PUB);
        void* sub = zmq_socket(ctx, ZMQ_SUB);

        zmq_bind(pub,    "tcp://127.0.0.1:15610");
        zmq_setsockopt(sub, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub, "tcp://127.0.0.1:15610");
        std::this_thread::sleep_for(50ms);

        std::atomic<int> sub_errno_val{0};

        // SUB 线程：在 recv() 上阻塞等待消息
        std::thread sub_thread([&]() {
            char buf[64];
            // zmq_recv() 没有 RCVTIMEO，永远阻塞——直到 ctx_shutdown()
            int n = zmq_recv(sub, buf, sizeof(buf), 0);
            if (n < 0) {
                sub_errno_val = zmq_errno();
                // ★ 收到 ETERM 后必须立即 close socket ★
                //   不能再用 sub 做任何操作
                zmq_close(sub);
            }
        });

        // 主线程：等 SUB 线程进入阻塞状态
        std::this_thread::sleep_for(50ms);

        // ① zmq_ctx_shutdown()：通知 ctx 进入关闭状态
        //    效果：所有阻塞中的 recv/send 立即返回 -1（ETERM）
        //    此函数立即返回，不等待
        zmq_ctx_shutdown(ctx);

        // ② 等待 SUB 线程处理 ETERM 并关闭 socket
        sub_thread.join();

        // ③ 关闭 PUB（此时 SUB 已在线程里关了）
        //    LINGER = 0：立即关闭，不等未发消息
        int linger = 0;
        zmq_setsockopt(pub, ZMQ_LINGER, &linger, sizeof(linger));
        zmq_close(pub);

        // ④ zmq_ctx_term()：所有 socket 都关了，立即返回
        zmq_ctx_term(ctx);

        print_check("阻塞中的 recv() 收到 ETERM",
                    sub_errno_val == ETERM,
                    ("errno=" + std::to_string(sub_errno_val.load()) +
                     " (" + zmq_strerror(sub_errno_val) + ")").c_str());
        print_check("关闭顺序正确，ctx_term() 正常返回", true);
        print_observe("zmq_ctx_shutdown() 是「通知所有阻塞操作退出」的信号枪。\n"
                      "线程收到 ETERM 后必须：\n"
                      "  1. 清理业务状态\n"
                      "  2. 调用 zmq_close(socket)\n"
                      "  3. 退出线程\n"
                      "只有这样，zmq_ctx_term() 才能正常返回。");
    }

    // ----------------------------------------------------------------
    // Step 4: ETERM 传播——ctx_shutdown 对所有 socket 生效
    // ----------------------------------------------------------------
    print_step(4, "ctx_shutdown() 中断同一 ctx 的所有 socket 操作");
    {
        void* ctx = zmq_ctx_new();
        void* sub1 = zmq_socket(ctx, ZMQ_SUB);
        void* sub2 = zmq_socket(ctx, ZMQ_SUB);

        zmq_setsockopt(sub1, ZMQ_SUBSCRIBE, "", 0);
        zmq_setsockopt(sub2, ZMQ_SUBSCRIBE, "", 0);
        zmq_connect(sub1, "tcp://127.0.0.1:19991");  // 连到不存在的地址
        zmq_connect(sub2, "tcp://127.0.0.1:19992");

        std::atomic<int> eterm_count{0};

        auto recv_thread = [&](void* sub) {
            char buf[8];
            if (zmq_recv(sub, buf, sizeof(buf), 0) < 0 && zmq_errno() == ETERM) {
                ++eterm_count;
                zmq_close(sub);
            }
        };

        std::thread t1(recv_thread, sub1);
        std::thread t2(recv_thread, sub2);
        std::this_thread::sleep_for(30ms);

        // 一次 shutdown，中断所有
        zmq_ctx_shutdown(ctx);
        t1.join(); t2.join();
        zmq_ctx_term(ctx);

        print_check("2 个阻塞的 SUB 都收到了 ETERM",
                    eterm_count == 2,
                    (std::to_string(eterm_count.load()) + "/2").c_str());
        print_observe("zmq_ctx_shutdown() 广播 ETERM 到同一 ctx 下的所有阻塞操作，\n"
                      "无论这些 socket 连到哪个端点。一次调用，全部中断。");
    }

    print_takeaway("无阻塞时：close所有socket → ctx_destroy；\n"
                   "  有阻塞线程：ctx_shutdown → 等各线程close → ctx_term；\n"
                   "  线程收到ETERM必须立即close socket。");
    print_footer();
}
