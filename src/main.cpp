// ================================================================
// ZMQ Pub/Sub 完整学习教程
// ================================================================
//
// 课程列表（按依赖顺序排列）：
//
//  Lesson 01 — Context and Sockets      ZMQ 的两层架构，PUB/SUB 类型约束
//  Lesson 02 — Bind and Connect         谁是稳定端点，inproc/tcp 传输协议
//  Lesson 03 — Subscriptions            前缀过滤，空订阅，多订阅，UNSUBSCRIBE
//  Lesson 04 — Slow Joiner Syndrome     connect() 异步导致的消息丢失及三种解法
//  Lesson 05 — Fan-out                  一对多广播，独立过滤，动态上下线
//  Lesson 06 — Fan-in                   多源汇聚，同源有序，动态扇入
//  Lesson 07 — High Water Mark          HWM 控制缓冲，静默丢弃，LINGER
//  Lesson 08 — Message Ordering         单连接有序，多帧原子性，跨源无序
//  Lesson 09 — Performance              inproc vs tcp 延迟/吞吐测量
//  Lesson 10 — Clean Shutdown           关闭顺序，ETERM，ctx_shutdown
//  Lesson 11 — Error Handling           常见错误码，zmq_strerror
//
// 阅读方式：
//   直接运行看输出（每个课题会打印步骤说明和验证结果），
//   同时对照 src/lessons/ 目录下对应的源文件阅读注释。
// ================================================================

#include <iostream>

// 每个 lesson 的入口函数声明
void lesson_01();
void lesson_02();
void lesson_03();
void lesson_04();
void lesson_05();
void lesson_06();
void lesson_07();
void lesson_08();
void lesson_09();
void lesson_10();
void lesson_11();

int main() {
    std::cout << "\n";
    std::cout << "╔══════════════════════════════════════════════════════════╗\n";
    std::cout << "║          ZMQ Pub/Sub 完整学习教程                        ║\n";
    std::cout << "║  阅读每个课题的源文件注释，理解每一步的原理               ║\n";
    std::cout << "╚══════════════════════════════════════════════════════════╝\n";

    lesson_01();
    lesson_02();
    lesson_03();
    lesson_04();
    lesson_05();
    lesson_06();
    lesson_07();
    lesson_08();
    lesson_09();
    lesson_10();
    lesson_11();

    std::cout << "\n";
    std::cout << "╔══════════════════════════════════════════════════════════╗\n";
    std::cout << "║  全部课题完成。                                           ║\n";
    std::cout << "║  下一步：用 publisher.exe / subscriber.exe 做跨进程实验。 ║\n";
    std::cout << "╚══════════════════════════════════════════════════════════╝\n";
    std::cout << "\n";
    return 0;
}
