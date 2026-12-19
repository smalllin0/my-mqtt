# my-mqtt

MQTT 异步客户端（基于 `net::ITransport` 字节流抽象）。

## 支持

- **长连接**：一个 `MqttClient` 对象维护一条到 broker 的连接，断线按指数退避自动重连。
- **明文 / TLS **：建链交给 `AsyncClient`，TLS 交给 `TlsClientStage`，本组件只做 MQTT 编解码与状态机——上层看不出底层是 1883 还是 8883。
- **QoS0 / QoS1 / QoS2**：QoS1 未确认消息重连后 DUP 重发；QoS2 完整 PUBREC → PUBREL → PUBCOMP 握手，按阶段重发且接收侧不重复投递；订阅表在重连后自动恢复。
- **遗嘱消息（LWT）**：`Config.will` 在 CONNECT 时带给 broker，客户端异常断开时由 broker 代发。
- **单线程状态**：所有协议状态只在 `MyBackground` 一条线程上改，无锁。
- **std::function 事件 + 一次性完成回调**：`Events` 用 `std::function`，`on_connect_done` 报告首次连接尝试的最终结果，一步驱动上层异步连接门面。
- **零拷贝发布**：`PublishRef()` 借用上层 buffer、不受 8KB 上限，`on_done` 回调通知回收，适合大 payload。

> **0.5.0**：新增 `PublishRef()`（借用式零拷贝发布 + `on_done` 回收通知），`Publish()` 保持不变。

## 不支持

- **MQTT 5**：只实现 MQTT 3.1.1（协议级 4）；AUTH、属性字段等 5.0 特性不解析。
- **接收方向的大报文**：解码器 `payload` 用 `std::vector` 动态分配，没有定长上限。异常关闭环境下超大 payload 可能分配失败——**要注意： broker 侧下发超大报文时可能因内存不足而失败**。

## 分层与线程模型

```text
  应用任务                  MyBackground 单线程            Timer 守护任务
    |                             |                              |
Publish/Subscribe ──投递命令──▶ ExecCommand ──▶ Append            |
    |                             |                              |
    |                        OnData ──▶ codec.Feed/Decode        |
    |                             |                        keepalive/reconnect
    |                        OnClosed ──▶ 删 transport         定时器到期
    |                             |                              |
    |                        Schedule 任务 ◀─────────────────────┘
```

- `OnReady` / `OnFail` / `Data` / `Closed` 回调都在 `MyBackground` 线程执行；
- 所有 `Events` 回调也在该线程执行——回调里可以直接调 `Publish()`（会排一个后续任务），但**不要调 `Stop()`**（`End()` 的等待依赖这条线程推进，会自己等自己）；
- `Events` 用 `std::function`，在 `Begin()` 时整体拷贝一次、之后只读；无需再传 `void* ctx`，直接捕获上下文即可；
- `Publish` / `Subscribe` / `Unsubscribe` 可在任意线程调用，内部拷贝参数后投递任务；
- `Begin` / `Stop` 从应用任务调用。

## 使用示例

```cpp
#include "my_mqtt.h"
#include "esp_event.h"      // IP_EVENT_STA_GOT_IP 等，确保 WiFi 已连

using namespace my;

static MqttClient* s_mqtt = nullptr;

void StartMqtt() {
    s_mqtt = new MqttClient();          // 必须堆分配，长驻

    MqttClient::Config cfg;
    cfg.host        = "192.168.1.10";   // IPv4 字面量；域名请先自行解析
    cfg.port        = 1883;             // TLS 用 8883
    cfg.client_id   = "esp32-dev01";
    cfg.keep_alive  = 60;               // 0 = 用 Kconfig 默认
    cfg.clean_session = true;
    cfg.use_tls     = false;

    MqttClient::Events ev;
    ev.on_state = [](MqttClient::State s) {
        ESP_LOGI("app", "MQTT state = %d", (int)s);
    };
    ev.on_message = [](const char* topic, const uint8_t* body, size_t len) {
        ESP_LOGI("app", "recv %s: %.*s", topic, (int)len, (char*)body);
    };
    // 一次性完成回调：首次连接成功/失败只回调一次，可直接驱动上层 ConnectAsync(done)
    ev.on_connect_done = [](const MqttClient::ConnectResult& r) {
        if (r.connected) {
            s_mqtt->Subscribe("dev/+/cmd", 1);
        } else {
            ESP_LOGE("app", "MQTT connect failed: %s (code=%u)",
                     r.reason ? r.reason : "", (unsigned)r.connack_code);
        }
    };

    if (!s_mqtt->Begin(cfg, ev)) {
        ESP_LOGE("app", "MQTT Begin 失败");
    }
}

// 发布（组件内部拷贝，上限 8KB，返回后 msg 可立即释放）
void Send() {
    const char* msg = "hello";
    s_mqtt->Publish("dev/01/state", msg, std::strlen(msg), /*qos=*/1);
}

// 零拷贝发布（大 payload：组件只借用 buffer，不受 8KB 限制）
// 关键：buffer 必须活到 on_done 触发；返回 false 则未接管，需自己回收。
void SendBig() {
    auto* buf = static_cast<char*>(malloc(64 * 1024));
    fill_payload(buf);
    bool accepted = s_mqtt->PublishRef(
        "dev/01/big", buf, 64 * 1024,
        [buf](const void*) { free(buf); },   // 组件消费完后回调，此刻才释放
        /*qos=*/0);
    if (!accepted) free(buf);                // 未接管：自行回收，on_done 不会触发
}

// 停止（退出/重启前；不要在事件回调里调）
void StopMqtt() {
    s_mqtt->Stop();
}
```

### TLS（8883）

```cpp
cfg.use_tls       = true;
cfg.port          = 8883;
cfg.tls_hostname  = "broker.example.com";   // 用于 SNI 与证书名校验
```

`TlsClient` 是全局单例，但 **hostname 已下沉到每条连接**（`TlsClient::Attach` 的第三个参数 / `TlsClientStage::SetHostname`）：本组件把自己的 `cfg.host`（或 `cfg.tls_hostname`）交给 `stage_`，所以和别的组件连不同域名时互不干扰，**不需要** `End()` 重配。默认用 IDF 内置根证书包（`ca_pem` 留空）；自签 CA 需自行改 `TlsClientConfig`（或 `TlsClient::AddCa`）。

### 遗嘱消息（LWT）

```cpp
cfg.will.topic   = "dev/01/offline";     // 必须非空，否则不启用遗嘱
cfg.will.payload = "gone";
cfg.will.len     = 4;                    // 可为 0（空遗嘱消息）
cfg.will.qos     = 1;                    // 0 / 1 / 2
cfg.will.retain  = true;
```

CONNECT 时会在可变头 flags 里置 WILL / WILL_QOS / WILL_RETAIN 位，payload 按 `client_id → will_topic → will_msg → username → password` 的固定顺序写入。broker 只在**异常断开**（网络中断、超时、进程退出）时发布遗嘱；主动 `Stop()` 走的是正常关闭路径，broker 会丢弃遗嘱。

字符串与 payload 只在 `Begin()` 调用期间使用，内部拷入定长缓冲；topic 超长会截断，payload 超过 `CONFIG_MY_MQTT_MAX_PAYLOAD` 会被截断（`WillConfig` 注释中有说明）。

### QoS2 语义

- **发布**：`Publish(topic, data, len, 2)` 后，客户端依次等 `PUBREC → PUBREL → PUBCOMP`，收到 PUBCOMP 才触发 `on_puback`，表示发布完成。
- **接收**：收到 QoS2 PUBLISH 先回 PUBREC，但**不立即回调** `on_message`；消息缓存在内部表，等 PUBREL 到达才投递并回 PUBCOMP。broker 重发 PUBLISH 只回 PUBREC，不会让应用重复收到。会话不保留（CONNACK session present=0）时会清空这张表。
- **重连**：按阶段重发——等 PUBREC 时重发 `PUBLISH(DUP=1)`；收到 PUBREC、等 PUBCOMP 时只重发 `PUBREL`（避免 broker 把 PUBLISH 当新消息）。
- **容量**：接收表由 `CONFIG_MY_MQTT_MAX_QOS2_RX` 控制（默认 4）。表满时 QoS2 消息降级为立即投递（至少一次），不会丢消息，日志会打警告。

## API

| 方法 | 线程 | 说明 |
|---|:-:|---|
| `bool Begin(cfg, ev)` | 应用任务 | 配置并异步建链；重复调用会先 `Stop()`。false = 参数/内存/定时器失败 |
| `void Stop()` | 应用任务 | 同步停止：清任务、删定时器、关连接、`End()` 等待回收。幂等 |
| `bool Publish(topic, data, len, qos=0)` | 任意 | 异步投递，组件内部拷贝（≤8KB）；`qos` 支持 0/1/2。false = 未连接/超限/队列满 |
| `bool PublishRef(topic, data, len, on_done, qos=0)` | 任意 | 零拷贝异步投递，无 8KB 上限。组件借用 `data`，消费完回调 `on_done(data)`；返回 false 则未接管、`on_done` 不触发，需自行回收 |
| `bool Subscribe(filter, qos=0)` | 任意 | 异步投递；订阅会被记住，重连后自动恢复 |
| `bool Unsubscribe(filter)` | 任意 | 异步投递退订；同时从本地订阅表移除 |
| `State GetState()` / `bool Connected()` | 任意 | 原子读连接状态 |

### 事件回调（`Events`，全在 MyBackground 线程）

所有回调均为 `std::function`，无 `ctx` 参数，直接捕获上下文。

- `on_state(State)`：`kIdle / kConnecting / kConnected / kOffline`。
- `on_connack(accepted, code)`：`accepted=true` 时 `code=0`；拒绝时 `code` 为 broker 返回码。
- `on_message(topic, payload, len)`：payload 缓冲区只在本次回调内有效，需要留存请自行拷贝。
- `on_puback(packet_id)`：QoS1 的 PUBACK / QoS2 的 PUBCOMP，即发布完成。
- `on_suback(packet_id)`：SUBACK / UNSUBACK 到达（可用 id 配对订阅）。
- `on_error(msg)`：协议错误 / 分配失败 / 解析错误（仅日志用途）。
- `on_connect_done(ConnectResult)`：**一次性**连接完成回调，一次 `Begin` 只触发一次，报告首次连接尝试的最终结果：
  - `connected=true`：首次 CONNACK 被接受（`reason=nullptr`）；
  - `connected=false`：CONNACK 被拒绝（`connack_code` 为 broker 返回码）或首次建链/TLS 失败（`reason` 给出原因）；
  - 触发后组件仍按退避自动重连，重连结果不再触发本回调，只走 `on_state` / `on_connack`。
  - `reason` 指向静态字符串，仅回调期间有效。

## 零拷贝发布 PublishRef（借用 buffer）

`Publish()` 会把 payload 拷进组件缓冲（≤8KB），返回后调用方可立即释放。`PublishRef()` 则相反：
组件直接借用上层 buffer、不拷贝、不受 8KB 上限，适合 MCP 大 JSON、截图等多 KB 负载。**唯一约束是 buffer 的生命周期**：

1. 返回 `true` = 组件已接管引用。buffer 必须保持有效且内容不变，直到 `on_done(payload)` 触发——那一刻组件已把 payload 编码进发送缓冲，回调带回原始指针，上层此刻才可 free / 归还内存池。
2. 返回 `false` = 未接管（未连接 / 队列满 / 无回调）。此时 `on_done` **不会**触发，buffer 由调用方自行回收。
3. `on_done` 与 `on_puback` 不是一回事：前者是"组件消费完 buffer"（近端、必然触发、可在此回收）；后者是"broker 确认收到"（远端、仅 QoS1/2、丢包时可能不触发）。**回收只需等 `on_done`。**
4. `on_done` 可能在 bg 任务（正常完成）或调用 `Stop()` 的线程（队列被 Clear）触发。回调里只做轻量回收，不要阻塞、不要调 `Stop()`。
5. QoS1/2 的重发不依赖上层 buffer：`PublishRef` 会把 ≤256B 的 payload 拷入内部重发缓冲（超限则无重发保障），重发用的是组件自己的拷贝。
6. 无论正常执行、离线丢弃、`stopping_` 跳过，还是 `Stop()` / 析构时队列清理，节点析构都会调用 `CmdFree`，从而**保证** `on_done` 恰好触发一次（前提是 `PublishRef` 返回 true）。

## 连接与重连行为

1. `Begin()` 发起连接；`OnReady` 拿到可用字节流后发 `CONNECT`，状态保持 `kConnecting`。
2. 收到 `CONNACK` 且返回码 0 → `kConnected`，触发订阅恢复与未确认消息重发（QoS1 DUP；QoS2 按阶段），退避归零；session present=0 时清空 QoS2 接收缓存。此时首次连接完成回调 `on_connect_done({true, ...})`。
3. TCP 建链失败 / TLS 握手失败 / 连接被关 / 解析错误 → `kOffline`，按 1→2→4→…→`CONFIG_MY_MQTT_RECONNECT_MAX_S` 秒退避重连。首次建链失败或 CONNACK 被拒绝时，`on_connect_done({false, ...})` 只报一次；后续重连结果不再触发它。
4. 底层接收超时设为 `2 × keep_alive`；每 0.75 倍周期无数据到达时发 `PINGREQ`。
5. 重连复用同一个 `AsyncClient`（其 `End()` 只停不销毁）和同一个 `TlsClientStage`。

## 资源与配置（Kconfig）

| 配置项 | 默认 | 作用 |
|---|:-:|---|
| `MY_MQTT_MAX_TOPIC_LEN` | 64 | topic 定长缓冲 |
| `MY_MQTT_MAX_PUBLISH_LEN` | 8192 | `Publish()` 内部拷贝的 payload 上限；`PublishRef()` 不受限 |
| `MY_MQTT_MAX_PAYLOAD` | 256 | 遗嘱 payload、QoS1/2 重发缓冲上限（不限制一次发布的长度） |
| `MY_MQTT_MAX_PENDING` | 8 | QoS1/2 待确认表容量 |
| `MY_MQTT_MAX_QOS2_RX` | 4 | QoS2 接收缓存（等 PUBREL）容量 |
| `MY_MQTT_MAX_SUBSCRIPTIONS` | 8 | 订阅表容量 |
| `MY_MQTT_KEEPALIVE` | 60 | 默认保活秒数 |
| `MY_MQTT_RECONNECT_MAX_S` | 60 | 重连最大退避秒数 |

内存量级（默认配置、idle）：`pending 8 × (64+256+~8) ≈ 2.6 KB` + `qos2_rx 4 × (64+256+~8) ≈ 1.3 KB` + `subs 8 × 65 ≈ 0.5 KB` + codec / vector 缓冲。遗嘱字段另占 `64+256 ≈ 0.3 KB`。命令与 group 缓冲按需分配。C3 这类内存紧的板子可调小 `MAX_PENDING` / `MAX_QOS2_RX` / `MAX_PAYLOAD`。
