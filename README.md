# ZMQ Pub/Sub 测试工程

## 目录结构

```
zmq_test/
├── CMakeLists.txt
├── include/
│   └── utils.h
└── src/
    ├── utils.cpp
    ├── publisher.cpp     # 独立 publisher 可执行文件
    ├── subscriber.cpp    # 独立 subscriber 可执行文件
    └── test_runner.cpp   # 全部测试（功能/性能/异常）
```

## 测试用例

| # | 名称 | 类型 |
|---|------|------|
| 1 | 单条消息收发 | 功能 |
| 2 | 主题过滤 | 功能 |
| 3 | 多订阅者广播 | 功能 |
| 4 | 10k 消息吞吐/延迟 (inproc) | 性能 |
| 5 | 绑定冲突 EADDRINUSE | 异常 |
| 6 | 连接无效端点超时 | 异常 |
| 7 | 对已关闭 socket 操作 | 异常 |
| 8 | ctx_term 中断阻塞 recv | 异常 |
| 9 | 消息顺序性 | 功能 |

## 构建

```bash
mkdir build && cd build
cmake .. -DCMAKE_BUILD_TYPE=Release
cmake --build .
```

Windows (MSVC):
```bash
cmake .. -G "Visual Studio 17 2022" -A x64
cmake --build . --config Release
```

## 运行

```bash
# 全部测试
./test_runner

# 独立 publisher/subscriber（跨进程测试）
./subscriber tcp://127.0.0.1:5555 TEST &
./publisher  tcp://127.0.0.1:5555 1000 1000 TEST
```

## 消息格式

```
[ topic(4B) | seq(8B int64) | timestamp_us(8B int64) ]
```
