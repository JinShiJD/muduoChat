# muduoChat

> 基于 **muduo** 网络库的**集群聊天服务器**：单机多线程 → nginx 四层负载均衡 → Redis 发布订阅跨服消息 → MySQL 持久化。
> 用 C++11 + CMake 从零实现，不依赖任何现成 IM 框架。

**技术栈**：C++11 · muduo（Reactor、多线程） · nginx（TCP stream 负载均衡） · Redis（发布/订阅，hiredis） · MySQL（C API + 连接池） · nlohmann/json · CMake · gdb

---

## 功能

- 注册 / 登录 / 注销；重复登录拦截（同一账号只允许一个在线连接）
- 一对一私聊、群聊；**离线消息**落库，上线后补发
- 好友添加与列表；群组创建、加群、群成员查询
- **跨服务器消息**：用户登录后订阅自己的 Redis 频道，消息经 Redis 转发到其所在节点
- 服务端异常/退出时，把在线用户统一重置为 offline（`SIGINT` 信号处理）

## 架构

```
                    ┌────────────┐
   ChatClient ─────▶│   nginx    │  stream 四层代理，upstream 权重负载均衡
   (控制台)         └─────┬──────┘
              ┌───────────┴───────────┐
              ▼                       ▼
     ┌─────────────────┐     ┌─────────────────┐
     │   ChatServer A  │     │   ChatServer B  │   ← 每个节点 muduo TcpServer + 4 个 I/O 线程
     │  ChatService    │     │  ChatService    │
     └───┬────┬────┬───┘     └───┬────┬────┬───┘
         │    │    │             │    │    │
         │    │    └──────┬──────┘    │    │
         │    │           ▼           │    │
         │    │      ┌─────────┐      │    │
         │    └─────▶│  Redis  │◀─────┘    │      PUBLISH / SUBSCRIBE  (channel = userid)
         │           └─────────┘           │
         └───────────────┬─────────────────┘
                         ▼
                  ┌─────────────┐
                  │    MySQL    │  user / friend / group / groupuser / offlinemessage
                  └─────────────┘
```

## 核心实现

### 1) 消息分发：一张 `msgid → handler` 表

`include/public.hpp` 定义 9 种消息类型（`LOGIN_MSG` / `REG_MSG` / `ONE_CHAT_MSG` / `GROUP_CHAT_MSG`…），`src/server/chatservice.cpp` 在构造函数里用 `std::bind` 注册回调到 `_msgHandlerMap`：

```cpp
_msgHandlerMap.insert({LOGIN_MSG, std::bind(&ChatService::login, this, _1, _2, _3)});
_msgHandlerMap.insert({ONE_CHAT_MSG, std::bind(&ChatService::oneChat, this, _1, _2, _3)});
// ...
```

`ChatServer::onMessage` 只做三件事：取字节流 → `json::parse` → 按 `msgid` 查表调用。**网络层与业务层完全解耦**，新增业务只加一行注册。

### 2) 一个用户一条连接：`_userConnMap` + 互斥锁

`unordered_map<int, TcpConnectionPtr> _userConnMap` 保存「在线用户 → 连接」，所有读写都在 `lock_guard<mutex>` 下进行。连接断开时 `clientCloseException` 反查并清理，同时更新 DB 状态、退订 Redis。

### 3) 跨服务器消息：Redis 发布订阅

`src/server/redis/redis.cpp` 用 hiredis 建了**两个独立上下文**：

| 上下文 | 用途 | 线程 |
|---|---|---|
| `_publish_context` | 只发 `PUBLISH` | 业务线程 |
| `_subscribe_context` | 只做 `SUBSCRIBE/UNSUBSCRIBE` | 独立 `detach` 线程 `observer_channel_message()` |

订阅线程里 `redisGetReply` 拿到的响应是三元数组，取 `element[1]`（频道=用户 id）和 `element[2]`（消息体）回调业务层 `handleRedisSubscribeMessage`。

**为什么这样设计**：`SUBSCRIBE` 命令本身会阻塞读响应，如果和 `PUBLISH` 共用一个连接，两个线程会抢同一个 socket 的响应。拆成两个连接 + 独立接收线程，是 hiredis 的推荐做法。

### 4) 消息路由规则（`oneChat` / `groupChat`）

```
目标在线（本地 _userConnMap 命中） → 直接 conn->send
目标不在本节点但在线（DB state=online） → redis.publish(toid, msg)，由目标所在节点投递
目标离线 → 写 offlinemessage 表，登录时批量取出并删除
```

### 5) 数据库访问

- `src/server/db/db.cpp` 封装 MySQL 连接；
- `include/server/model/*.hpp` 四个 Model：`usermodel` / `friendmodel` / `groupmodel` / `offlinemessagemodel`；
- `commonConnection/` 另有一份 **MySQL 连接池**（`CommonConnectionPool` + `Connection`）实现，作为连接复用优化。

## 快速开始

```bash
# 依赖：muduo / hiredis / mysqlclient / nginx
cd clusterChat
mkdir build && cd build && cmake .. && make -j
./bin/ChatServer 127.0.0.1 6000        # 参数：监听 IP、端口
./bin/ChatClient                       # 另一个终端启动客户端
```

集群部署：启动多个 `ChatServer`（不同端口）→ nginx `stream` 块 `upstream` 指向它们并 `proxy_pass`。

## 目录结构

```
clusterChat/
├── include/            public.hpp、chatserver.hpp、chatservice.hpp、model/、redis/
├── src/server/         chatserver.cpp、chatservice.cpp、main.cpp、db/、model/、redis/
├── src/client/         main.cpp（控制台客户端）
├── thirdparty/json.hpp 单头文件 JSON 库
└── CMakeLists.txt
commonConnection/       独立的 MySQL 连接池实现
```
