#ifndef MY_MQTT_CODEC_H
#define MY_MQTT_CODEC_H

#include <variant>
#include <string>
#include <vector>
#include <cstdint>
#include <cstddef>

// 编解码：
//   1. Feed: 流式就地解码 —— 喂进来的数据立刻消费，不缓存整包；
//            只缓存"必要的小块"：变长长度标量、可变头 var_buf_、预分配的 payload。
//            一次 Feed 里若有多个包，剩余字节才放进极小的 pending_，无需调用方重喂。
//   2. Encode: MqttCodec 对象 -> 字节流
// "分发处理"属于客户端状态机，不放在本文件。

namespace my
{
    /// @brief 报文类型
    enum PacketType : uint8_t {
        MQTT_CONNECT     = 1,    // 客户端发起连接请求
        MQTT_CONNACK     = 2,    // 服务端连接确认
        MQTT_PUBLISH     = 3,    // 发布/转发实际业务消息
        MQTT_PUBACK      = 4,    // QoS 1 送达确认
        MQTT_PUBREC      = 5,    // QoS 2 接收确认（第一步）
        MQTT_PUBREL      = 6,    // QoS 2 释放确认（第二步）
        MQTT_PUBCOMP     = 7,    // QoS 2 完成确认（第三步）
        MQTT_SUBSCRIBE   = 8,    // 订阅
        MQTT_SUBACK      = 9,    // 订阅确认
        MQTT_UNSUBSCRIBE = 10,   // 取消订阅
        MQTT_UNSUBACK    = 11,   // 取消订阅确认
        MQTT_PINGREQ     = 12,   // 心跳请求
        MQTT_PINGRESP    = 13,   // 心跳响应
        MQTT_DISCONNECT  = 14,   // 主动断开
        MQTT_AUTH        = 15    // 增强认证（MQTT 5）
    };

    /// @brief CONNECT 可变头 flags 字节的位定义
    /// @note bit0（保留位）必须为 0；本实现不会置它。
    enum ConnectFlag : uint8_t {
        MQTT_CF_CLEAN_SESSION = 0x02,  // bit1：清除会话；1=丢弃旧会话，0=恢复会话
        MQTT_CF_WILL_FLAG     = 0x04,  // bit2：遗嘱标志；置位时 payload 里跟遗嘱主题+遗嘱消息
        MQTT_CF_WILL_QOS1     = 0x08,  // bit3-4：遗嘱 QoS（01=QoS1）
        MQTT_CF_WILL_QOS2     = 0x10,  // bit3-4：遗嘱 QoS（10=QoS2）
        MQTT_CF_WILL_RETAIN   = 0x20,  // bit5：遗嘱是否 retain
        MQTT_CF_PASSWORD      = 0x40,  // bit6：payload 里是否带密码字段
        MQTT_CF_USERNAME      = 0x80,  // bit7：payload 里是否带用户名字段
    };

    /// @brief PUBLISH 固定头低 4 位
    enum PublishFlag : uint8_t {
        MQTT_PF_RETAIN   = 0x01,  // bit0：保留标志，服务端需留存该消息
        MQTT_PF_QOS1     = 0x02,  // bit1：QoS 位（01=QoS1）
        MQTT_PF_QOS2     = 0x04,  // bit2：QoS 位（10=QoS2）
        MQTT_PF_DUP      = 0x08,  // bit3：重发标志，重连重发未确认消息时置 1
        MQTT_PF_QOS_MASK = 0x06,  // QoS 两位掩码，取 (flags & mask) >> 1 得 0/1/2
    };

    /// @brief CONNECT 可变头
    struct ConnectHeader {
        char            protocol_name[6];   // 00 04 'M' 'Q' 'T' 'T'：2 字节长度 + 4 字节协议名
        uint8_t         protocol_level;     // 4 = MQTT 3.1.1
        uint8_t         flags_;             // 见 ConnectFlag
        uint16_t        keep_alive;         // 保活秒数；服务端在此时间 1.5 倍内无报文则断开
    };
    /// @brief CONNACK 可变头
    struct ConnackHeader {
        uint8_t         flags_;             // bit0 = session present（仅 clean_session=0 时有意义）
        uint8_t         return_code;        // 0 = 接受；非 0 = 拒绝（如 0x01 协议版本不支持）
    };
    /// @brief PUBLISH QoS0 可变头
    struct PublishQos0Header {
        uint16_t        topic_name_len;     // topic 字节数（大端）
        std::string     topic_name;
    };
    /// @brief PUBLISH QoS1/2 可变头
    struct PublishQos12Header {
        uint16_t        topic_name_len;     // topic 字节数（大端）
        uint16_t        packet_id;          // 报文标识符，QoS1/2 确认流程靠它配对
        std::string     topic_name;
    };
    /// @brief SUBSCRIBE / UNSUBSCRIBE / 各类确认报文的可变头
    struct Sub_UnSubHeader {
        uint16_t        packet_id;          // 大端；SUBACK/UNSUBACK 用相同 id 回应
    };

    /// @brief 可变头类型联合
    using Header = std::variant<
        ConnectHeader,
        ConnackHeader,
        PublishQos0Header,
        PublishQos12Header,
        Sub_UnSubHeader
    >;

    /// @brief 可变头容器
    struct VarHeader {
        size_t  len;        // 可变报头字节数（不含固定头与 payload）
        Header  header;     // 可变报头，实际类型由报文类型决定
    };

    /// @brief MQTT报文的编解码器（流式就地消费，最小必要缓存）
    /// @warning 不缓存整包、不缓存调用方喂进来的全部字节。Feed() 就地推进解析状态机，
    ///          只在三处保存"继续解析所必需"的状态：
    ///            1) 变长剩余长度：用标量累计（len_value_/len_mul_/len_bytes_），最多 4 字节；
    ///            2) 可变头：攒在 var_buf_，够长后一次性解入 variant；
    ///            3) payload：解出可变头得知长度后一次性预分配，后续 Feed 直接写入其尾部。
    ///          仅当一次 Feed 里含多个报文时，剩余报文的字节才暂存于 pending_（极小）。
    /// @note 典型用法（每片数据只喂一次，绝不重喂）：
    ///       auto r = codec.Feed(p, n);        // 网络收到一片就地解析
    ///       if (r == kOk) { 取走 PacketKind/VHeader/Body; }
    ///       // 若这一片里粘了多包：先取走上面这包，再循环 Decode() 取 pending_ 里的后续包
    ///       for (;;) {
    ///           auto r2 = codec.Decode();
    ///           if (r2 != kOk) break;          // 取走结果后继续；非 kOk 退出
    ///       }
    /// @note 结果含义：
    ///       kNeedMore    = 连可变头都没齐（长度字节/可变头字节不够），等下一次 Feed()。
    ///       kHeaderReady = 可变头已解出、payload 未齐；VHeader() 可提前拿 topic/packet_id，
    ///                      Body() 是已收到的部分 payload（只有前 size() 字节有效）。
    ///       kOk          = 一整包收齐；用访问器取走结果。
    ///       kError       = 协议错误（第 4 字节仍续位、长度非法、类型不支持）。
    /// @note 一个 codec 对象同一时刻只跟踪一条报文，访问器结果保持到下一次解析出新包首字节。
    class MqttCodec {
    public:
        enum class Result : uint8_t {
            kOk,           // 完整报文（含 payload）已解出
            kNeedMore,     // 数据不足，需 Feed
            kHeaderReady,  // 可变头成功解出、进入 payload
            kError,        // 协议错误
        };

        MqttCodec() = default;


        Result Feed(const uint8_t* data, size_t len);
        Result Decode();

        /// @brief pending_ 中尚未解析的字节数（粘包剩余，正常单包为 0；流控/诊断用）
        size_t Buffered() const { return pending_.size(); }

        bool Encode(std::vector<uint8_t>& out) const;

        /// @brief 构造 CONNECT
        /// @param will_topic   遗嘱主题；nullptr / 空串表示不启用遗嘱（此时其余 will_* 参数被忽略）
        /// @param will_msg     遗嘱消息二进制内容；可为 nullptr（此时 will_len 应为 0，表示空遗嘱消息）
        /// @param will_qos     遗嘱 QoS，仅 0/1/2 有效（越界按 0 处理）
        /// @param will_retain  遗嘱 retain 标志
        /// @note CONNECT payload 字段顺序固定：client_id → [will_topic, will_msg] → [username] → [password]
        void MakeConnect(const char* client_id, uint16_t keep_alive, bool clean_session = true,
                         const char* username = nullptr, const char* password = nullptr,
                         const char* will_topic = nullptr, const void* will_msg = nullptr,
                         size_t will_len = 0, uint8_t will_qos = 0, bool will_retain = false);

        void MakePublish(uint8_t qos, const char* topic, const void* body, size_t body_len, uint16_t packet_id = 0, bool retain = false);
        void MakeSubscribe(uint16_t packet_id, const char* topic, uint8_t qos);
        /// @brief 构造 UNSUBSCRIBE：固定头 0xA2，可变头 packet_id，payload 仅 topic（无 qos 字节）
        void MakeUnsubscribe(uint16_t packet_id, const char* topic);

        // QoS1/2 确认报文（仅 2 字节 packet_id 可变头）
        void MakePuback(uint16_t packet_id);   ///< PUBACK：QoS1 送达确认，flags=0
        void MakePubrec(uint16_t packet_id);   ///< PUBREC：QoS2 第一步，flags=0
        void MakePubrel(uint16_t packet_id);   ///< PUBREL：QoS2 第二步，flags 固定为 0x02
        void MakePubcomp(uint16_t packet_id);  ///< PUBCOMP：QoS2 第三步，flags=0

        /// @brief 构造 PINGREQ / DISCONNECT：固定头 2 字节，无可变头无 payload
        void MakePingreq()   { type_ = MQTT_PINGREQ;    flags_ = 0; var_header_ = {}; payload_.clear(); }
        void MakeDisconnect(){ type_ = MQTT_DISCONNECT; flags_ = 0; var_header_ = {}; payload_.clear(); }

        // --- 访问器（解码结果；kOk 后保持到下一包首字节到来）---
        PacketType PacketKind() const { return type_; }
        uint8_t    PacketFlags() const { return flags_; }
        uint32_t   Remaining() const { return remain_length_; }
        /// @brief 取可变头；需按 PacketKind() 用 std::get<T>() 取对应字段
        const VarHeader& VHeader() const { return var_header_; }
        /// @brief 取 payload 缓冲；有效字节数见 BodySize()
        /// @note 因预分配到最终长度，kHeaderReady 时 vector 尾部是未写的，
        ///       调用方必须只读 [0, BodySize())；kOk 时 BodySize() == Body().size()
        const std::vector<uint8_t>& Body() const { return payload_; }
        /// @brief payload 中有效（已收到）的字节数：kHeaderReady=已收部分，kOk=整包长度
        size_t BodySize() const { return payload_got_; }
        static size_t EncodeLength(uint32_t value, uint8_t* out);
        static Result DecodeLength(const uint8_t* data, size_t len, uint32_t& value, size_t& bytes);

    private:
        /// @brief 解析阶段（跨 Decode 调用保持）
        enum class Stage : uint8_t {
            kFixed,       // 固定头：1 字节类型/标志 + 剩余长度变长整数
            kVarHeader,   // 可变头：攒够字节后一次性解入 variant
            kPayload,     // 消息体：增量追加
        };

        // --- 粘包剩余（唯一的"多字节"暂存，只在一次 Feed 含多包时非空）---
        std::vector<uint8_t> pending_;      // 本包解完后 Feed 里还没轮到的后续报文字节

        // 解析进度

        Stage                   stage_{Stage::kFixed};  // 当前解析阶段
        bool                    fixed_decoded_{false};  // 固定头首字节已解出
        bool                    vheader_decoded_{false};// 本包可变头已解出
        bool                    vheader_enough_{false}; // PUBLISH 的 var_need_ 是否已由 topic 长度算出
        uint32_t                len_value_{0};          // 剩余长度（逐字节累加，不存原始字节）
        uint32_t                len_mul_{1};            // 变长整数当前位权
        size_t                  var_need_{0};           // 本包可变头总长
        size_t                  payload_need_{0};       // 本包 payload 总长
        size_t                  payload_got_{0};        // payload 已写入字节数（写游标，配合预分配的 payload_）
        std::vector<uint8_t>    var_buf_;               // 可变头缓存（攒够 var_need_ 再解码）
        uint8_t                 len_bytes_{0};          // 长度字节数收集数量（上限 4）

        // --- 解出的报文字段（kOk 后保持到调用方读走）---
        PacketType              type_{MQTT_CONNECT}; // 消息类型
        uint8_t                 flags_{0};           // 消息标志
        uint32_t                remain_length_{0};   // 剩余长度
        VarHeader               var_header_{};       // 可变头部
        std::vector<uint8_t>    payload_;            // 消息体（增量累积）

        static void AppendString(std::vector<uint8_t>& out, const char* s);
        /// @brief 构造仅含 packet_id 的确认报文（PUBACK/PUBREC/PUBREL/PUBCOMP）
        void MakeAckPacket(PacketType type, uint16_t packet_id, uint8_t flags);
        /// @brief 就地消费 data 推进状态机，解出一整包即返回 kOk；off 为消费到的位置
        /// @note 数据不够时只保留必要状态（长度标量/var_buf_/预分配 payload_），不缓存整块 data
        Result Parse(const uint8_t* data, size_t len, size_t& off);
        /// @brief 根据类型算出可变头总长；PUBLISH 要先读到 2 字节 topic 长度
        /// @return kOk / kNeedMore（topic 长度还没到）/ kError（非法类型）
        Result PrepareVarHeader();
        /// @brief 一包收齐后把解析进度复位到 kFixed（保留报文字段供调用方读）
        void   FinishPacket();
        bool   DecodeVarHeader(const uint8_t* data, size_t end, size_t& pos);
        bool   EncodeVarHeader(std::vector<uint8_t>& out) const;
    };

} // namespace my

#endif // MY_MQTT_CODEC_H
