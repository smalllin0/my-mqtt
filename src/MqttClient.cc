#include "my_mqtt.h"

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <new>
#include <vector>

#include "esp_log.h"
#include "freertos/FreeRTOS.h"
#include "freertos/timers.h"

#include "AsyncClient.h"
#include "ITransport.h"
#include "my_background.h"
#include "my_tls.h"
#include "mqtt_codec.h"

// 未 reconfigure 时给默认值，保证先于 Kconfig 生成也能编译
#ifndef CONFIG_MY_MQTT_MAX_TOPIC_LEN
#define CONFIG_MY_MQTT_MAX_TOPIC_LEN 64
#endif
#ifndef CONFIG_MY_MQTT_MAX_PAYLOAD
#define CONFIG_MY_MQTT_MAX_PAYLOAD 256
#endif
#ifndef CONFIG_MY_MQTT_MAX_PUBLISH_LEN
#define CONFIG_MY_MQTT_MAX_PUBLISH_LEN 8192
#endif
#ifndef CONFIG_MY_MQTT_MAX_PENDING
#define CONFIG_MY_MQTT_MAX_PENDING 8
#endif
#ifndef CONFIG_MY_MQTT_MAX_QOS2_RX
#define CONFIG_MY_MQTT_MAX_QOS2_RX 4
#endif
#ifndef CONFIG_MY_MQTT_MAX_SUBSCRIPTIONS
#define CONFIG_MY_MQTT_MAX_SUBSCRIPTIONS 8
#endif
#ifndef CONFIG_MY_MQTT_KEEPALIVE
#define CONFIG_MY_MQTT_KEEPALIVE 60
#endif
#ifndef CONFIG_MY_MQTT_RECONNECT_MAX_S
#define CONFIG_MY_MQTT_RECONNECT_MAX_S 60
#endif

namespace my {
    namespace {

        constexpr const char* TAG = "MqttClient";

        constexpr size_t kMaxTopic = CONFIG_MY_MQTT_MAX_TOPIC_LEN;
        constexpr size_t kMaxPayload = CONFIG_MY_MQTT_MAX_PAYLOAD;
        /// 发布命令的 payload 上限：按实际长度堆分配，不占 Impl 的静态内存
        constexpr size_t kMaxPublishLen = CONFIG_MY_MQTT_MAX_PUBLISH_LEN;
        constexpr size_t kMaxPending = CONFIG_MY_MQTT_MAX_PENDING;
        constexpr size_t kMaxQos2Rx = CONFIG_MY_MQTT_MAX_QOS2_RX;
        constexpr size_t kMaxSubs = CONFIG_MY_MQTT_MAX_SUBSCRIPTIONS;
        constexpr uint8_t kBackoffMaxS = CONFIG_MY_MQTT_RECONNECT_MAX_S;

        /// @brief 定长拷贝（保证结尾 0），返回有效长度
        size_t CopyStr(char* dst, size_t cap, const char* src) {
            if (!src || cap == 0) { if (cap) dst[0] = 0; return 0; }
            size_t n = std::strlen(src);
            if (n >= cap) n = cap - 1;
            std::memcpy(dst, src, n);
            dst[n] = 0;
            return n;
        }

        /// @brief 命令
        enum class CmdKind : uint8_t { 
            kPublish,       // 发布
            kSubscribe,     // 订阅
            kUnsubscribe    // 取消订阅
        };

        /// @brief QoS2 发布握手阶段（QoS0/1 固定 kNone）
        enum class Qos2TxStage : uint8_t {
            kNone,          // QoS0/1：不参与 QoS2 握手
            kWaitPubrec,    // QoS2：PUBLISH 已发，等 PUBREC
            kWaitPubcomp,   // QoS2：PUBREL 已发，等 PUBCOMP
        };

        /// @brief 待确认发布（保存重连后重建 PUBLISH / PUBREL 所需的原始字段）
        struct PendingPub {
            bool        used{false};                // 是否已使用
            bool        retain{false};              // 是否保留
            uint8_t     qos{0};                     // QoS0/1/2
            Qos2TxStage stage{Qos2TxStage::kNone};  // 仅 QoS2 有意义
            uint16_t    pid{0};                     // PUBLISH/PUBREL 的 packet id
            uint16_t    body_len{0};                // PUBLISH 的 payload 长度
            char        topic[kMaxTopic]{};         // PUBLISH 的 topic
            uint8_t     body[kMaxPayload]{};        // PUBLISH 的 payload
        };

        /// @brief QoS2 已收到 PUBLISH 但还没收到 PUBREL 的消息
        /// @note 收到 PUBREL 才把消息投递给应用，避免重发 PUBLISH 导致重复可见（恰好一次）。
        struct Qos2Rx {
            bool     used{false};           // 是否已使用
            uint16_t pid{0};                // PUBLISH 的 packet id
            char     topic[kMaxTopic]{};    // PUBLISH 的 topic
            uint16_t body_len{0};           // PUBLISH 的 payload 长度
            uint8_t  body[kMaxPayload]{};   // PUBLISH 的 payload
        };

        struct Subscription {
            bool    used{false};
            char    topic[kMaxTopic]{};
            uint8_t qos{0};
        };

    }  // namespace

// ============================================================
// Impl：全部协议状态只由 MyBackground 单线程改写
// ============================================================
struct MqttClient::Impl {
    /// @brief 应用线程投递到后台的命令
    /// @note payload 两种归属：owned（Publish，组件 malloc 并释放）/ borrowed（PublishRef，借上层指针，
    ///       组件不释放，只在 CmdFree 里回调 on_done 通知上层回收）。二者互斥，buf 字段共用。
    struct Command {
        Impl*    self{nullptr};
        CmdKind  kind{CmdKind::kPublish};
        char     topic[kMaxTopic]{};
        const uint8_t* body{nullptr};  // owned: malloc 的拷贝；borrowed: 上层 buffer；空 payload 为 nullptr
        size_t   len{0};
        uint8_t  qos{0};
        bool     retain{false};
        bool     borrowed{false};           // true = 借用上层 buffer，不 malloc / 不 free
        MqttClient::PublishDone on_done;    // 借用模式的回收通知（CmdFree 里触发一次）
    };

    // --- 配置快照（Begin 时拷贝，字符串 owns 在定长数组里）---
    char     host_[64]{};
    uint16_t port_{1883};
    char     client_id_[kMaxTopic]{};
    char     username_[kMaxTopic]{};
    char     password_[kMaxTopic]{};
    bool     has_user_{false};
    bool     has_pass_{false};
    uint16_t keep_alive_s_{60};
    bool     clean_session_{true};
    // 遗嘱：Begin 时从 Config 拷入，之后指针可释放
    char     will_topic_[kMaxTopic]{};
    uint8_t  will_msg_[kMaxPayload]{};
    uint16_t will_len_{0};
    uint8_t  will_qos_{0};
    bool     will_retain_{false};
    bool     has_will_{false};
    bool     use_tls_{false};

    MqttClient::Events events_{};

    // --- 状态（原子部分供应用线程读）---
    std::atomic<MqttClient::State> state_{MqttClient::State::kIdle};
    std::atomic<bool>              stopping_{false};
    bool                           connect_done_fired_{false};  // bg 独占，只由 FireConnectDone 改

    // --- 后台独占状态 ---
    TlsClientStage           stage_;                    // 声明在 client_ 前：析构时 client_ 先销毁，stage 后销毁
    AsyncClient              client_;                   // 
    net::ITransport*         transport_{nullptr};       // 
    MqttCodec                codec_;                    // 解码器（逐片 Feed，跨调用保状态）
    MqttCodec                tx_codec_;                 // 
    std::vector<uint8_t>     tx_;                       // 复用组包缓冲
    uint8_t                  backoff_s_{1};             // 
    TimerHandle_t            keepalive_timer_{nullptr}; // 
    TimerHandle_t            reconnect_timer_{nullptr}; // 
    PendingPub               pending_[kMaxPending];     // 
    Qos2Rx                   qos2_rx_[kMaxQos2Rx];      // QoS2 接收去重 / 延迟投递缓存
    Subscription             subs_[kMaxSubs];           //  
    uint16_t                 next_pid_{1};              // 下一个 publish pid

    // ---- 应用线程 -> 后台 ----
    /// @param on_done 非空 = 借用模式（不拷贝 body、不受 kMaxPublishLen 限制），组件消费完后回调用来回收。
    /// @note 返回 false 时组件未接管：借用模式下 on_done 不会被调用，buffer 归调用方处理。
    bool Post(CmdKind kind, const char* topic, const void* body, size_t len, uint8_t qos, bool retain, MqttClient::PublishDone on_done = nullptr) {
        if (stopping_.load(std::memory_order_acquire)) return false;
        // 用 nothrow 自建 Command，走便捷 Schedule（避免 BgTask::emplace 的 throwing new）
        Command* c = new (std::nothrow) Command();
        if (!c) {
            ESP_LOGW(TAG, "命令分配失败（topic=%s）", topic ? topic : "");
            return false;
        }
        c->self = this;
        c->kind = kind;
        CopyStr(c->topic, kMaxTopic, topic);
        c->len = len;
        c->qos = qos;
        c->retain = retain;
        c->borrowed = static_cast<bool>(on_done);
        c->on_done = std::move(on_done);
        if (c->borrowed) {
            // 借用模式：只存上层指针，不拷贝、不检查 kMaxPublishLen
            c->body = static_cast<const uint8_t*>(body);
        } else if (len && body) {
            // 拥有模式：按实际长度拷贝，受上限约束
            if (len > kMaxPublishLen) {
                ESP_LOGW(TAG, "payload %u 超过上限 %u，丢弃", static_cast<unsigned>(len),
                         static_cast<unsigned>(kMaxPublishLen));
                delete c;
                return false;
            }
            c->body = static_cast<const uint8_t*>(std::malloc(len));
            if (!c->body) {
                ESP_LOGW(TAG, "payload 分配失败 len=%u", static_cast<unsigned>(len));
                delete c;
                return false;
            }
            std::memcpy(const_cast<uint8_t*>(c->body), body, len);
        }
        if (!MyBackground::GetInstance().Schedule("MqttCmd", &Impl::CmdTask, &Impl::CmdFree, c)) {
            // 入队失败：owned 释放自己的拷贝；borrowed 不碰上层 buffer，也不回调 on_done
            // （契约：返回 false = 组件未接管，由调用方自行回收）
            if (!c->borrowed) std::free(const_cast<uint8_t*>(c->body));
            delete c;
            return false;
        }
        return true;
    }

    void SetState(MqttClient::State s) {
        state_.store(s, std::memory_order_release);
        if (events_.on_state) events_.on_state(s);
    }

    void ReportError(const char* msg) {
        ESP_LOGW(TAG, "%s", msg);
        if (events_.on_error) events_.on_error(msg);
    }

    /// @brief 一次性连接完成回调：一次 Begin 只报首次连接尝试的最终结果。
    /// @note 在 bg 线程调用（CONNACK / OnFail 都在此线程）；重连结果仍走 on_state/on_connack。
    void FireConnectDone(bool connected, const char* reason, uint8_t connack_code = 0) {
        if (connect_done_fired_) return;
        connect_done_fired_ = true;
        if (events_.on_connect_done) {
            MqttClient::ConnectResult result;
            result.connected = connected;
            result.reason = reason;
            result.connack_code = connack_code;
            events_.on_connect_done(result);
        }
    }

    // ---- 后台任务：命令 ----
    static bool CmdTask(void* arg) {
        auto* c = static_cast<Command*>(arg);
        if (c && c->self && !c->self->stopping_.load(std::memory_order_acquire)) {
            c->self->ExecCommand(*c);
        }
        return false;   // 一次性
    }
    static void CmdFree(void* arg) {
        auto* c = static_cast<Command*>(arg);
        if (c != nullptr) {
            if (c->borrowed) {
                // 借用模式：组件已不再引用上层 buffer（SendPublish 内部已编进 tx_），
                // 此刻回调通知上层回收。CmdFree 由 TaskWrapper 析构保证在所有路径触发：
                // 正常执行完 / 离线丢弃 / stopping 跳过 / Stop 与析构时队列 Clear。
                if (c->on_done) c->on_done(c->body);
            } else {
                std::free(const_cast<uint8_t*>(c->body));
            }
            delete c;
        }
    }

    void ExecCommand(const Command& c) {
        if (state_.load(std::memory_order_acquire) != MqttClient::State::kConnected || !transport_) {
            ESP_LOGW(TAG, "离线期间丢弃命令 kind=%d", (int)c.kind);
            return;
        }
        switch (c.kind) {
          case CmdKind::kPublish: {
            const uint16_t pid = (c.qos > 0) ? AllocPid() : 0;
            if (!SendPublish(c.topic, c.body, c.len, c.qos, pid, c.retain, false)) {
                ReportError("PUBLISH 发送失败");
                if (pid) ClearPending(pid);
                return;
            }
            if (pid) RecordPending(c, pid);
            break;
          }
          case CmdKind::kSubscribe: {
            const uint16_t pid = AllocPid();
            if (!pid) { ReportError("packet id 耗尽"); return; }
            if (!SendSubscribe(pid, c.topic, c.qos)) { ReportError("SUBSCRIBE 发送失败"); return; }
            ESP_LOGI(TAG, "SUBSCRIBE 已发 pid=%u topic=%s qos=%u", (unsigned)pid, c.topic,
                     (unsigned)c.qos);
            for (size_t i = 0; i < kMaxSubs; ++i) {
                if (!subs_[i].used) {
                    subs_[i].used = true;
                    CopyStr(subs_[i].topic, kMaxTopic, c.topic);
                    subs_[i].qos = c.qos;
                    break;
                }
            }
            break;
          }
          case CmdKind::kUnsubscribe: {
            const uint16_t pid = AllocPid();
            if (!pid) { ReportError("packet id 耗尽"); return; }
            tx_codec_.MakeUnsubscribe(pid, c.topic);
            if (!tx_codec_.Encode(tx_)) { tx_.clear(); return; }
            if (!SendRaw(tx_.data(), tx_.size())) { tx_.clear(); return; }
            tx_.clear();
            for (size_t i = 0; i < kMaxSubs; ++i) {
                if (subs_[i].used && std::strcmp(subs_[i].topic, c.topic) == 0) {
                    subs_[i].used = false;
                }
            }
            break;
          }
        }
    }

    // ---- 后台任务：保活 / 重连（定时器只投递，不在此碰状态）----
    static bool KeepaliveTask(void* arg) {
        auto* self = static_cast<Impl*>(arg);
        if (!self || self->stopping_.load(std::memory_order_acquire)) return false;
        if (self->state_.load(std::memory_order_acquire) == MqttClient::State::kConnected) {
            self->SendPingreq();
        }
        return false;
    }
    static bool ReconnectTask(void* arg) {
        auto* self = static_cast<Impl*>(arg);
        if (!self || self->stopping_.load(std::memory_order_acquire)) return false;
        if (self->state_.load(std::memory_order_acquire) == MqttClient::State::kConnected) return false;
        ESP_LOGI(TAG, "重连（退避 %u s）", (unsigned)self->backoff_s_);
        self->DoConnect();
        return false;
    }

    // ---- 连接回调（后台线程）----
    static void ReadyThunk(void* ctx, net::ITransport* t) {
        static_cast<Impl*>(ctx)->OnReady(t);
    }
    static void FailThunk(void* ctx, err_t err) {
        static_cast<Impl*>(ctx)->OnFail(err);
    }
    static void DataThunk(void* ctx, const uint8_t* data, size_t len) {
        static_cast<Impl*>(ctx)->OnData(data, len);
    }
    static void ClosedThunk(void* ctx) {
        static_cast<Impl*>(ctx)->OnClosed();
    }

    void OnReady(net::ITransport* t) {
        if (stopping_.load(std::memory_order_acquire)) {
            // 已在 Stop 流程：连接刚交付就关掉，交给 End() 收尾
            t->Close();
            return;
        }
        transport_ = t;
        // ITransport 默认 0=永不超时：必须设，否则对端不回包连 ClosedCallback 都等不到
        const uint16_t rx = keep_alive_s_ ? static_cast<uint16_t>(keep_alive_s_ * 2) : 30;
        t->SetRxTimeout(rx);
        t->DataCallback(&Impl::DataThunk, this);
        t->ClosedCallback(&Impl::ClosedThunk, this);
        // 重装保活定时器（每次连接重建）
        ArmKeepalive();
        if (!SendConnect()) {
            ReportError("CONNECT 发送失败");
            t->Close();
        }
        // state 仍为 kConnecting，等 CONNACK
    }

    void OnFail(err_t err) {
        if (stopping_.load(std::memory_order_acquire)) return;
        ESP_LOGW(TAG, "建链失败 err=%d", (int)err);
        if (use_tls_) ESP_LOGW(TAG, "  TLS 原因：%s", TlsClient::GetInstance().LastError());
        // 首次建链（TCP/TLS）失败也是一次确定的连接结果，通知上层。
        // 之后组件仍按退避自动重连；重连成功仍会走 CONNACK，但 one-shot 闸门已关。
        FireConnectDone(false, "connect failed");
        ScheduleReconnect();
    }

    void OnData(const uint8_t* data, size_t len) {
        if (!transport_) return;
        // 收到任何字节都算活跃：重置保活
        ArmKeepalive();

        MqttCodec::Result r = codec_.Feed(data, len);
        while (r == MqttCodec::Result::kOk) {
            HandlePacket();
            r = codec_.Decode();   // 处理同一片里粘的后续包
        }
        if (r == MqttCodec::Result::kError) {
            ReportError("MQTT 报文解析错误，关闭连接");
            transport_->Close();
        }
        // kNeedMore / kHeaderReady：等下一片
    }

    void OnClosed() {
        // 底层连接已回收（ConnTransport 已把 conn_ 置空），此时 delete 适配器安全
        if (transport_) {
            transport_->DataCallback(nullptr, nullptr);
            transport_->ClosedCallback(nullptr, nullptr);
            delete transport_;
            transport_ = nullptr;
        }
        if (stopping_.load(std::memory_order_acquire)) return;
        ScheduleReconnect();
    }

    // ---- 定时器回调（Timer 守护任务：只投递任务）----
    static void KeepaliveTimerCb(TimerHandle_t t) {
        auto* self = static_cast<Impl*>(pvTimerGetTimerID(t));
        if (self) MyBackground::GetInstance().Schedule("MqttKeep", &Impl::KeepaliveTask, nullptr, self);
    }
    static void ReconnectTimerCb(TimerHandle_t t) {
        auto* self = static_cast<Impl*>(pvTimerGetTimerID(t));
        if (self) MyBackground::GetInstance().Schedule("MqttRecon", &Impl::ReconnectTask, nullptr, self);
    }

    void ArmKeepalive() {
        if (!keepalive_timer_ || !keep_alive_s_) return;
        // 0.75 倍保活周期，至少 1 秒
        uint32_t period = static_cast<uint32_t>(keep_alive_s_) * 3 / 4;
        if (period < 1) period = 1;
        xTimerChangePeriod(keepalive_timer_, pdMS_TO_TICKS(period * 1000), 0);
        xTimerReset(keepalive_timer_, 0);
    }

    void ArmReconnect() {
        if (!reconnect_timer_) return;
        xTimerChangePeriod(reconnect_timer_, pdMS_TO_TICKS(backoff_s_ * 1000), 0);
        xTimerReset(reconnect_timer_, 0);
    }

    /// @brief 指数回退重新连接
    void ScheduleReconnect() 
    {
        SetState(MqttClient::State::kOffline);
        // 退避：1,2,4,... 封顶（成功 CONNACK 后归 1）
        if (backoff_s_ < kBackoffMaxS) backoff_s_ = static_cast<uint8_t>(backoff_s_ * 2);
        if (backoff_s_ > kBackoffMaxS) backoff_s_ = kBackoffMaxS;
        ArmReconnect();
    }

    // ---- 报文分发（后台线程）----
    void HandlePacket() {
        switch (codec_.PacketKind()) {
          case MQTT_CONNACK: {
            auto* h = std::get_if<ConnackHeader>(&codec_.VHeader().header);
            if (!h || h->return_code != 0) {
                const uint8_t rc = h ? h->return_code : 0xff;
                ESP_LOGW(TAG, "CONNACK 拒绝 rc=%u", (unsigned)rc);
                if (events_.on_connack) events_.on_connack(false, rc);
                FireConnectDone(false, "CONNACK refused", rc);
                if (transport_) transport_->Close();
                return;
            }
            if (events_.on_connack) events_.on_connack(true, 0);
            // session present=0：broker 没保留会话，清掉 QoS2 接收缓存，防止 pid 冲突与槽位泄漏
            const bool session_present = (h->flags_ & 0x01) != 0;
            if (!session_present) {
                for (auto& r : qos2_rx_) r.used = false;
            }
            backoff_s_ = 1;              // 成功：退避归零
            SetState(MqttClient::State::kConnected);
            ArmKeepalive();
            RestoreAfterReconnect();     // 恢复订阅 + 按阶段重发未确认 QoS1/2
            FireConnectDone(true, nullptr, 0);
            break;
          }
          case MQTT_PUBLISH: {
            const uint8_t qos = (codec_.PacketFlags() >> 1) & 0x03;
            const auto& vh = codec_.VHeader();
            const char* topic = nullptr;
            uint16_t pid = 0;
            if (qos == 0) {
                auto* h = std::get_if<PublishQos0Header>(&vh.header);
                if (h) topic = h->topic_name.c_str();
            } else {
                auto* h = std::get_if<PublishQos12Header>(&vh.header);
                if (h) { topic = h->topic_name.c_str(); pid = h->packet_id; }
            }
            if (!topic) { ReportError("PUBLISH 可变头类型不符"); break; }
            const size_t body_len = codec_.BodySize();
            const uint8_t* body = codec_.Body().data();

            if (qos == 2) {
                // QoS2：先回 PUBREC；消息缓存到 PUBREL 到达才投递，保证恰好一次。
                if (!pid) break;   // QoS2 必须带 packet id（codec 已保证，这里防御）
                tx_codec_.MakePubrec(pid);
                if (tx_codec_.Encode(tx_)) { SendRaw(tx_.data(), tx_.size()); tx_.clear(); }

                // 同一 pid 已在表 = broker 重发的 PUBLISH：只回 PUBREC，保留缓存等 PUBREL，
                // 不重复缓存也不重复投递（broker 收到 PUBREC 后会推进到 PUBREL）
                bool duplicate = false;
                size_t free_slot = kMaxQos2Rx;
                for (size_t i = 0; i < kMaxQos2Rx; ++i) {
                    if (!qos2_rx_[i].used) {
                        if (free_slot == kMaxQos2Rx) free_slot = i;
                    } else if (qos2_rx_[i].pid == pid) {
                        duplicate = true;
                        break;
                    }
                }
                if (duplicate) break;

                if (free_slot < kMaxQos2Rx) {
                    auto& s = qos2_rx_[free_slot];
                    s.used = true;
                    s.pid = pid;
                    CopyStr(s.topic, kMaxTopic, topic);
                    s.body_len = static_cast<uint16_t>(std::min<size_t>(body_len, kMaxPayload));
                    if (s.body_len) std::memcpy(s.body, body, s.body_len);
                } else {
                    // 表满：降级为立即投递（至少一次），不丢消息；可调大 Kconfig 容量
                    ESP_LOGW(TAG, "QoS2 接收表满 pid=%u，降级为立即投递", (unsigned)pid);
                    if (events_.on_message) events_.on_message(topic, body, body_len);
                }
                break;
            }

            // QoS0 / QoS1：立即投递
            if (events_.on_message) events_.on_message(topic, body, body_len);
            if (qos == 1 && pid && transport_) {
                tx_codec_.MakePuback(pid);
                if (tx_codec_.Encode(tx_)) { SendRaw(tx_.data(), tx_.size()); tx_.clear(); }
            }
            break;
          }
          case MQTT_PUBACK: {
            auto* h = std::get_if<Sub_UnSubHeader>(&codec_.VHeader().header);
            if (h) {
                ClearPending(h->packet_id);
                if (events_.on_puback) events_.on_puback(h->packet_id);
            }
            break;
          }
          case MQTT_PUBREC: {
            auto* h = std::get_if<Sub_UnSubHeader>(&codec_.VHeader().header);
            if (!h) break;
            const uint16_t pid = h->packet_id;
            // 找到对应 QoS2 待发项并推进到等 PUBCOMP；找不到也要回 PUBREL（规范要求）
            for (size_t i = 0; i < kMaxPending; ++i) {
                if (pending_[i].used && pending_[i].qos == 2 && pending_[i].pid == pid) {
                    pending_[i].stage = Qos2TxStage::kWaitPubcomp;
                    break;
                }
            }
            tx_codec_.MakePubrel(pid);
            if (tx_codec_.Encode(tx_)) { SendRaw(tx_.data(), tx_.size()); tx_.clear(); }
            break;
          }
          case MQTT_PUBREL: {
            auto* h = std::get_if<Sub_UnSubHeader>(&codec_.VHeader().header);
            if (!h) break;
            const uint16_t pid = h->packet_id;
            // 收到 PUBREL 才投递，随后回 PUBCOMP；重复 PUBREL 也回 PUBCOMP 但不重复投递
            for (size_t i = 0; i < kMaxQos2Rx; ++i) {
                if (qos2_rx_[i].used && qos2_rx_[i].pid == pid) {
                    auto& s = qos2_rx_[i];
                    if (events_.on_message) {
                        events_.on_message(s.topic, s.body, s.body_len);
                    }
                    s.used = false;   // 回调在单线程内同步完成，此刻释放安全
                    break;
                }
            }
            tx_codec_.MakePubcomp(pid);
            if (tx_codec_.Encode(tx_)) { SendRaw(tx_.data(), tx_.size()); tx_.clear(); }
            break;
          }
          case MQTT_PUBCOMP: {
            auto* h = std::get_if<Sub_UnSubHeader>(&codec_.VHeader().header);
            if (h) {
                ClearPending(h->packet_id);
                // 与 QoS1 的 PUBACK 共用一个"发布完成"回调
                if (events_.on_puback) events_.on_puback(h->packet_id);
            }
            break;
          }
          case MQTT_SUBACK:
          case MQTT_UNSUBACK: {
            auto* h = std::get_if<Sub_UnSubHeader>(&codec_.VHeader().header);
            if (h) {
                if (codec_.PacketKind() == MQTT_SUBACK) {
                    // SUBACK payload 是每个 topic filter 的授权 QoS（0x80 = 被 broker 拒绝）
                    const auto& body = codec_.Body();
                    for (size_t i = 0; i < body.size(); ++i) {
                        if (body[i] == 0x80) {
                            ESP_LOGW(TAG, "SUBACK pid=%u filter[%u] 被拒绝 (0x80)",
                                     (unsigned)h->packet_id, (unsigned)i);
                        } else {
                            ESP_LOGI(TAG, "SUBACK pid=%u filter[%u] granted qos=%u",
                                     (unsigned)h->packet_id, (unsigned)i, (unsigned)body[i]);
                        }
                    }
                    if (body.empty()) {
                        ESP_LOGI(TAG, "SUBACK pid=%u (无返回码)", (unsigned)h->packet_id);
                    }
                }
                if (events_.on_suback) events_.on_suback(h->packet_id);
            }
            break;
          }
          case MQTT_PINGRESP:
            break;   // 活跃已在 OnData 里重置
          default:
            break;
        }
    }

    /// @brief CONNACK 成功后：恢复订阅、按阶段重发未确认消息
    /// @note clean_session=true 时 broker 会丢会话，这里无条件重订阅保证一致
    void RestoreAfterReconnect() {
        for (size_t i = 0; i < kMaxSubs; ++i) {
            if (subs_[i].used) {
                const uint16_t pid = AllocPid();
                if (!pid) break;
                SendSubscribe(pid, subs_[i].topic, subs_[i].qos);
            }
        }
        for (size_t i = 0; i < kMaxPending; ++i) {
            if (!pending_[i].used) continue;
            const auto& p = pending_[i];
            if (p.qos == 2 && p.stage == Qos2TxStage::kWaitPubcomp) {
                // 已收到 PUBREC：只重发 PUBREL。重发 PUBLISH 会让 broker 重新回 PUBREC，
                // 而 PUBREL 对不知道该 pid 的 broker 也会得到 PUBCOMP，符合协议。
                tx_codec_.MakePubrel(p.pid);
                if (tx_codec_.Encode(tx_)) { SendRaw(tx_.data(), tx_.size()); tx_.clear(); }
            } else {
                // QoS1 或 QoS2 等 PUBREC：重发 PUBLISH(DUP=1)
                SendPublish(p.topic, p.body, p.body_len, p.qos, p.pid, p.retain, true);
            }
        }
    }

    // ---- 发送 ----
    bool SendRaw(const uint8_t* data, size_t len) {
        if (!transport_) return false;
        // kWriteCopy：底层拷一份后自动 Flush（不带 kWriteMore）
        return transport_->Append(data, len, net::kWriteCopy);
    }

    bool SendConnect() {
        tx_codec_.MakeConnect(client_id_, keep_alive_s_, clean_session_,
                              has_user_ ? username_ : nullptr,
                              has_pass_ ? password_ : nullptr,
                              has_will_ ? will_topic_ : nullptr,
                              will_len_ ? will_msg_ : nullptr,
                              will_len_, will_qos_, will_retain_);
        if (!tx_codec_.Encode(tx_)) { tx_.clear(); return false; }
        const bool ok = SendRaw(tx_.data(), tx_.size());
        tx_.clear();
        return ok;
    }

    bool SendPublish(const char* topic, const void* body, size_t len,
                     uint8_t qos, uint16_t pid, bool retain, bool dup) {
        tx_codec_.MakePublish(qos, topic, body, len, pid, retain);
        // DUP 位在固定头 bit3：重发时在编码后把首字节置位
        if (!tx_codec_.Encode(tx_)) { tx_.clear(); return false; }
        if (dup && !tx_.empty()) tx_[0] = static_cast<uint8_t>(tx_[0] | MQTT_PF_DUP);
        const bool ok = SendRaw(tx_.data(), tx_.size());
        tx_.clear();
        return ok;
    }

    bool SendSubscribe(uint16_t pid, const char* topic, uint8_t qos) {
        tx_codec_.MakeSubscribe(pid, topic, qos);
        if (!tx_codec_.Encode(tx_)) { tx_.clear(); return false; }
        const bool ok = SendRaw(tx_.data(), tx_.size());
        tx_.clear();
        return ok;
    }

    void SendPingreq() {
        tx_codec_.MakePingreq();
        if (tx_codec_.Encode(tx_)) SendRaw(tx_.data(), tx_.size());
        tx_.clear();
    }

    // ---- packet id / pending ----
    uint16_t AllocPid() {
        for (uint16_t n = 0; n < 0xffff; ++n) {
            uint16_t id = static_cast<uint16_t>(next_pid_++);
            if (id == 0) { ++next_pid_; continue; }   // 0 非法
            bool used = false;
            for (size_t i = 0; i < kMaxPending; ++i) {
                if (pending_[i].used && pending_[i].pid == id) { used = true; break; }
            }
            if (!used) return id;
        }
        return 0;
    }

    void RecordPending(const Command& c, uint16_t pid) {
        if (c.len > kMaxPayload) {
            // 已发出，但 pending 表只能存 kMaxPayload 字节：不记录，避免重连后重发截断报文
            ESP_LOGW(TAG, "payload %u > 重发缓冲 %u，QoS%u 消息无重发保障",
                     static_cast<unsigned>(c.len), static_cast<unsigned>(kMaxPayload),
                     static_cast<unsigned>(c.qos));
            return;
        }
        for (size_t i = 0; i < kMaxPending; ++i) {
            if (!pending_[i].used) {
                pending_[i].used = true;
                pending_[i].pid = pid;
                pending_[i].qos = c.qos;
                pending_[i].stage = (c.qos == 2) ? Qos2TxStage::kWaitPubrec : Qos2TxStage::kNone;
                pending_[i].retain = c.retain;
                CopyStr(pending_[i].topic, kMaxTopic, c.topic);
                pending_[i].body_len = static_cast<uint16_t>(c.len);
                if (c.len) std::memcpy(pending_[i].body, c.body, pending_[i].body_len);
                return;
            }
        }
        ESP_LOGW(TAG, "pending 表满，QoS1/2 消息无重发保障");
    }

    void ClearPending(uint16_t pid) {
        for (size_t i = 0; i < kMaxPending; ++i) {
            if (pending_[i].used && pending_[i].pid == pid) {
                pending_[i].used = false;
                return;
            }
        }
    }

    /// @brief 建立连接
    bool DoConnect() 
    {
        // stage 复用：等上一轮彻底归还（IsBusy=false）再连，避免串台
        if (use_tls_ && stage_.IsBusy()) {
            ESP_LOGW(TAG, "TLS stage 仍忙，推迟本次连接");
            xTimerChangePeriod(reconnect_timer_, pdMS_TO_TICKS(1000), 0);
            xTimerReset(reconnect_timer_, 0);
            return false;
        }
        if (!client_.Connect(host_, port_)) {
            ESP_LOGE(TAG, "Connect 发起失败");
            ScheduleReconnect();
            return false;
        }
        return true;
    }

    /// @brief 构建配置
    bool BuildConfig(const MqttClient::Config& cfg) 
    {
        if (!cfg.host) { ESP_LOGE(TAG, "host 为空"); return false; }
        CopyStr(host_, sizeof(host_), cfg.host);
        port_ = cfg.port ? cfg.port : 1883;
        CopyStr(client_id_, kMaxTopic, cfg.client_id ? cfg.client_id : "");
        has_user_ = cfg.username != nullptr;
        has_pass_ = cfg.password != nullptr;
        if (has_user_) CopyStr(username_, kMaxTopic, cfg.username);
        if (has_pass_) CopyStr(password_, kMaxTopic, cfg.password);
        keep_alive_s_ = cfg.keep_alive ? cfg.keep_alive : CONFIG_MY_MQTT_KEEPALIVE;
        clean_session_ = cfg.clean_session;
        use_tls_ = cfg.use_tls;

        has_will_ = cfg.will.topic && cfg.will.topic[0] != '\0';
        if (has_will_) {
            CopyStr(will_topic_, kMaxTopic, cfg.will.topic);
            will_len_ = static_cast<uint16_t>(std::min<size_t>(cfg.will.len, kMaxPayload));
            if (will_len_ && cfg.will.payload) {
                std::memcpy(will_msg_, cfg.will.payload, will_len_);
            } else {
                will_len_ = 0;   // 空遗嘱消息（长度为 0）
            }
            will_qos_ = cfg.will.qos > 2 ? 0 : cfg.will.qos;
            will_retain_ = cfg.will.retain;
        } else {
            will_len_ = 0;
            will_qos_ = 0;
            will_retain_ = false;
        }
        return true;
    }

    /// @brief 启动异步Mqtt客户端
    /// @param cfg 客户端配置
    /// @param ev 客户端组件回调
    bool Start(const MqttClient::Config& cfg, const MqttClient::Events& ev) 
    {
        if (!BuildConfig(cfg)) return false;
        events_ = ev;

        // client_ 回调（一次设置，重连复用同一个对象）
        client_.OnReady(&Impl::ReadyThunk, this);
        client_.OnFail(&Impl::FailThunk, this);
        client_.SetNoDelay(true);

        if (use_tls_) {
            TlsClientConfig tc;
            if (!TlsClient::GetInstance().Begin(tc)) {
                ESP_LOGE(TAG, "TlsClient::Begin 失败：%s", TlsClient::GetInstance().LastError());
                return false;
            }
            const char* sni = cfg.tls_hostname ? cfg.tls_hostname : cfg.host;
            if (!stage_.SetHostname(sni)) {
                ESP_LOGE(TAG, "TLS hostname 非法（超长，上限 %u）：%s",
                         static_cast<unsigned>(kTlsHostMax - 1), sni);
                return false;
            }
            stage_.SetHandshakeTimeout(cfg.handshake_timeout ? cfg.handshake_timeout : 15);
            client_.SetStage(&TlsClientStage::Run, &stage_);
        } else {
            client_.SetStage(nullptr, nullptr);
        }

        // 定时器（one-shot，回调只投递任务）
        if (!keepalive_timer_) {
            keepalive_timer_ = xTimerCreate(
                                            "MqttKa", 
                                            pdMS_TO_TICKS(1000), 
                                            pdFALSE,
                                            this, 
                                            &Impl::KeepaliveTimerCb);
        }
        if (!reconnect_timer_) {
            reconnect_timer_ = xTimerCreate(
                                            "MqttRc", 
                                            pdMS_TO_TICKS(1000), 
                                            pdFALSE,
                                            this, 
                                            &Impl::ReconnectTimerCb);
        }
        if (!keepalive_timer_ || !reconnect_timer_) {
            ESP_LOGE(TAG, "定时器创建失败");
            return false;
        }

        // 复位协议状态
        ResetPending();
        for (auto& r : qos2_rx_) r.used = false;
        for (auto& s : subs_) s.used = false;
        backoff_s_ = 1;
        next_pid_  = 1;
        connect_done_fired_ = false;   // 每次 Begin 重置一次性完成回调闸门

        SetState(MqttClient::State::kConnecting);
        return DoConnect();
    }

    void ResetPending() {
        for (auto& p : pending_) p.used = false;
    }

    /// @brief 停止（应用线程）：清任务 -> 摘回调/删定时器 -> 关连接 -> End
    /// @note transport 的 delete 统一在 OnClosed（后台线程）里做，避免与 Stop 竞争。
    ///       End() 保证返回时所有 ClosedCallback 已跑完。
    void StopImpl() 
    {
        stopping_.store(true, std::memory_order_release);

        // 清掉所有本组件投递的后台任务（CmdFree 会释放 Command）
        auto& bg = MyBackground::GetInstance();
        bg.Clear("MqttCmd");
        bg.Clear("MqttKeep");
        bg.Clear("MqttRecon");

        if (keepalive_timer_) { xTimerDelete(keepalive_timer_, 0); keepalive_timer_ = nullptr; }
        if (reconnect_timer_) { xTimerDelete(reconnect_timer_, 0); reconnect_timer_ = nullptr; }

        // 摘回调 + 关闭：此刻连接可能还活着，Close 触发回收 -> OnClosed（后台线程）
        if (transport_) {
            transport_->DataCallback(nullptr, nullptr);
            transport_->ClosedCallback(nullptr, nullptr);
            transport_->Close();
        }

        client_.End();   // 等所有连接回收 + ClosedCallback 跑完（OnClosed 里 delete transport）

        if (transport_) {   // 兜底：极端情况下 Closed 没跑到
            delete transport_;
            transport_ = nullptr;
        }

        ResetPending();
        for (auto& r : qos2_rx_) r.used = false;
        for (auto& s : subs_) s.used = false;
        SetState(MqttClient::State::kIdle);
        stopping_.store(false, std::memory_order_release);
    }
};

// ============================================================
// MqttClient 公共接口（薄转发到 Impl）
// ============================================================

MqttClient::MqttClient() : impl_(new (std::nothrow) Impl()) 
{
    if (!impl_) ESP_LOGE(TAG, "MqttClient Impl 分配失败");
}

MqttClient::~MqttClient() {
    if (!impl_) return;
    Stop();
    delete impl_;
    impl_ = nullptr;
}

/// @brief 启动客户端
bool MqttClient::Begin(const Config& cfg, const Events& ev) 
{
    if (!impl_) return false;
    // 若已在运行，先干净停止（Stop 内部会复位 stopping_）
    if (impl_->state_.load(std::memory_order_acquire) != State::kIdle ||
        impl_->transport_ != nullptr) {
        Stop();
    }
    impl_->stopping_.store(false, std::memory_order_release);
    return impl_->Start(cfg, ev);
}

/// @brief 停止客户端
void MqttClient::Stop() 
{
    if (!impl_) return;
    // Stop 幂等：状态 idle 且无 transport 时直接返回
    if (impl_->state_.load(std::memory_order_acquire) == State::kIdle &&
        impl_->transport_ == nullptr) {
        return;
    }
    impl_->StopImpl();
}

bool MqttClient::Publish(const char* topic, const void* payload, size_t len, uint8_t qos) 
{
    if (!impl_ || qos > 2) return false;
    return impl_->Post(CmdKind::kPublish, topic, payload, len, qos, false);
}

bool MqttClient::PublishRef(const char* topic, const void* payload, size_t len,
                            PublishDone on_done, uint8_t qos) {
    if (!impl_ || qos > 2 || !on_done) return false;
    // 借用模式由非空 on_done 标识；Post 不会拷贝 payload，也不检查 8KB 上限。
    // 返回 true 表示已接管引用——调用方必须等 on_done 才释放 buffer；
    // 返回 false 表示未接管，on_done 不会被调用，buffer 归调用方自行处理。
    return impl_->Post(CmdKind::kPublish, topic, payload, len, qos, false, std::move(on_done));
}

bool MqttClient::Subscribe(const char* topic_filter, uint8_t qos) {
    if (!impl_ || qos > 1) return false;
    return impl_->Post(CmdKind::kSubscribe, topic_filter, nullptr, 0, qos, false);
}

bool MqttClient::Unsubscribe(const char* topic_filter) {
    if (!impl_) return false;
    return impl_->Post(CmdKind::kUnsubscribe, topic_filter, nullptr, 0, 0, false);
}

MqttClient::State MqttClient::GetState() const {
    return impl_ ? impl_->state_.load(std::memory_order_acquire) : State::kIdle;
}

}  // namespace my
