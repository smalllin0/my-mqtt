#ifndef MY_MQTT_H_
#define MY_MQTT_H_

#include <cstddef>
#include <cstdint>

namespace my {

/// @brief MQTT 3.1.1 客户端（长连接 + 自动重连 + QoS0/1/2 + 遗嘱消息）
///
/// 【分层】
///   建链（TCP / TLS）由 my-asynctcp 的 AsyncClient + my-tls 的 TlsClientStage 负责，
///   本类从 OnReady 拿到 net::ITransport* 后接手，只做 MQTT 编解码与状态机。
///
/// 【线程模型】
///   - 所有协议状态（transport / codec / pending / packet_id）只在 MyBackground 单线程上改；
///   - OnReady / OnFail / Data / Closed 回调都在该线程执行，事件回调也在该线程执行
///     （回调里可以直接 Publish / Subscribe，投递的任务排在后面）；
///   - Publish / Subscribe / Unsubscribe 可在任意线程调用，内部投递给 bg (后台任务)；
///   - Stop() 从调用线程同步收尾：摘回调 -> 关传输 -> delete 包装 -> AsyncClient::End()。
///     不要在事件回调里调 Stop()（End 的等待依赖后台线程推进，会自己等自己）。
///
/// 【一次一条连接】
///   一个对象只维护一条到 broker 的连接；断线后按指数退避自动重连，重连复用同一个
///   AsyncClient（End 只停不销毁）。需要连多个 broker 就建多个 MqttClient。
///
/// 【QoS】
///   - QoS0：发完即忘；
///   - QoS1：packet id + PUBACK，未确认消息在重连后 DUP 重发（至少一次）；
///   - QoS2：完整的 PUBREC → PUBREL → PUBCOMP 握手（恰好一次）。
///     发布侧按阶段重发（等 PUBREC 重发 PUBLISH，等 PUBCOMP 重发 PUBREL）；
///     接收侧先把消息缓存到 PUBREL 到达才回调 on_message，保证不重复投递。
///     接收 QoS2 缓存容量见 CONFIG_MY_MQTT_MAX_QOS2_RX，表满时降级为立即投递（至少一次），不丢消息。
///   - 遗嘱消息（LWT）：Config.will 在 CONNECT 时带给 broker，异常断开时由 broker 代发。
///
/// 【约束】
///   - 发布 payload 按实际长度堆分配，上限见 CONFIG_MY_MQTT_MAX_PUBLISH_LEN（默认 8KB），
///     超限的 Publish 返回 false；遗嘱消息与 QoS1/2 重发缓冲仍受 CONFIG_MY_MQTT_MAX_PAYLOAD 限制；
///   - client_id / username / password / topic 共用 CONFIG_MY_MQTT_MAX_TOPIC_LEN 定长缓冲（存 N-1 字节）；
///   - 建链前必须确保 WiFi 已连；TLS 的 hostname 按连接设置（Cfg.tls_hostname，
///     缺省用 cfg.host），下沉到 TlsClientStage，与全局 TlsClient 默认名互不干扰（见 README）。
class MqttClient {
public:
    /// @brief 连接状态（GetState 原子读；事件回调里给的是同一份状态）
    enum class State : uint8_t {
        kIdle,          // 未开始 / 已 Stop
        kConnecting,    // TCP(+TLS) 建立中，或等 CONNACK
        kConnected,     // CONNACK 返回 0，可收发
        kOffline,       // 连接丢失，退避重连中
    };

    /// @brief 遗嘱消息（Last Will and Testament）
    /// @note 异常断开（非 DISCONNECT）时由 broker 代发到 topic；正常 Stop() 不会触发。
    ///       字符串/数据指针只在 Begin() 调用期间使用，内部会拷贝到定长缓冲。
    struct WillConfig {
        const char* topic{nullptr};     // 遗嘱 topic；nullptr / 空串 = 不启用遗嘱（其余字段被忽略）
        const void* payload{nullptr};   // 遗嘱消息内容；nullptr 时发送长度为 len 的空消息
        size_t      len{0};             // 遗嘱消息字节数；超过 CONFIG_MY_MQTT_MAX_PAYLOAD 会被截断
        uint8_t     qos{0};             // 遗嘱 QoS 0/1/2；非法值按 0 处理
        bool        retain{false};      // 遗嘱 retain 标志
    };

    /// @brief 连接与建链参数
    /// @note 字符串指针只在 Begin() 调用期间使用，内部会拷贝到定长缓冲，之后可释放。
    struct Config {
        const char* host{nullptr};              // broker IPv4 点分十进制（DNS 由上层解析）
        const char* client_id{nullptr};         // 客户端 ID；nullptr 或空串会用 "mqtt-<mac 后 4 字节>"
        const char* username{nullptr};          // 可选用户名
        const char* password{nullptr};          // 可选密码
        uint16_t    port{1883};                 // 明文 1883 / TLS 8883
        uint16_t    keep_alive{0};              // 保活秒数；0 = 用 CONFIG_MY_MQTT_KEEPALIVE
        WillConfig  will{};                     // 遗嘱消息；topic 为空则不启用
        bool        clean_session{true};        // true = 清除会话；false = 请求恢复会话
        bool        use_tls{false};             // true = 走 TlsClientStage 握手（8883）
        const char* tls_hostname{nullptr};      // SNI / 证书名；nullptr = 用 host
        uint16_t    handshake_timeout{15};      // TLS 握手超时秒数；0 = 不设（不建议）
    };

    /// @brief 事件回调（全部在 MyBackground 线程执行；可为 nullptr）
    /// @note 回调里不要做阻塞操作（会挡住所有连接）；不要调 Stop()。
    struct Events {
        void (*on_state)(void* ctx, State state){nullptr};                      // 连接状态变化
        void (*on_connack)(void* ctx, bool accepted, uint8_t code){nullptr};    // CONNACK 结果
        void (*on_message)(void* ctx, const char* topic,
                           const uint8_t* payload, size_t len){nullptr};        // 收到 PUBLISH
        void (*on_puback)(void* ctx, uint16_t packet_id){nullptr};              // QoS1 PUBACK / QoS2 PUBCOMP（发布完成）
        void (*on_suback)(void* ctx, uint16_t packet_id){nullptr};              // SUBACK / UNSUBACK
        void (*on_error)(void* ctx, const char* msg){nullptr};                  // 协议/分配错误
        void* ctx{nullptr};
    };

    MqttClient();
    ~MqttClient();

    MqttClient(const MqttClient&)            = delete;
    MqttClient& operator=(const MqttClient&) = delete;

    /// @brief 配置并建链（异步；成功后走 on_state(kConnecting)）
    /// @return false = 参数非法 / 内存不足；true 只表示已发起，结果看事件回调
    /// @note 重复调用会先 Stop() 再重新开始。
    bool Begin(const Config& cfg, const Events& ev);

    /// @brief 停止并回收（同步；幂等）
    /// @note 不在回调里调用，见类注释。
    void Stop();

    /// @brief 发布消息（任意线程；异步投递）
    /// @return false = 未连接 / 参数超限 / 投递失败；true = 已入后台发送队列
    /// @param qos 支持 0 / 1 / 2（2 = 完整 PUBREC/PUBREL/PUBCOMP 握手）
    bool Publish(const char* topic, const void* payload, size_t len, uint8_t qos = 0);

    /// @brief 订阅（任意线程；异步投递）
    bool Subscribe(const char* topic_filter, uint8_t qos = 0);

    /// @brief 取消订阅（任意线程；异步投递）
    bool Unsubscribe(const char* topic_filter);

    State GetState() const;
    bool  Connected() const { return GetState() == State::kConnected; }

private:
    struct Impl;
    Impl* impl_{nullptr};   // pimpl：内部状态不进公共头（TLS / codec / FreeRTOS 都藏在 .cc）
};

}  // namespace my

#endif  // MY_MQTT_H_
