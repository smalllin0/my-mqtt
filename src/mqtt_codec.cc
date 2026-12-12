#include "mqtt_codec.h"

#include <algorithm>
#include <cstring>

namespace my {

    /// @brief MQTT 剩余长度变长整数：低 7 位存数据，bit7 为续位，小端序（低组在前）
    /// @note 最多 4 字节，可表示 0 ~ 268435455（256MB-1）
    size_t MqttCodec::EncodeLength(uint32_t value, uint8_t* out) {
        size_t n = 0;
        do {
            uint8_t digit = value % 128;
            value /= 128;
            if (value) digit |= 0x80;
            out[n++] = digit;
        } while (value);
        return n;
    }

    /// @brief 解码长度，MQTT协议中使用的可变字节整数
    /// @param data 数据源
    /// @param len 数据长度
    /// @param value 输出长度
    /// @param bytes 输出消耗字节数
    /// @return 解码结果
    MqttCodec::Result MqttCodec::DecodeLength(const uint8_t* data, size_t len, uint32_t& value, size_t& bytes) 
    {
        value = 0;
        bytes = 0;
        uint32_t mul = 1;
        for (size_t i = 0; i < 4; ++i) {
            if (i >= len) return Result::kNeedMore;
            const uint8_t digit = data[i];
            value += static_cast<uint32_t>(digit & 0x7f) * mul;
            ++bytes;
            if (!(digit & 0x80)) return Result::kOk;
            mul *= 128;
        }
        return Result::kError;   // 第 4 字节仍有续位 = 非法变长长度
    }

    void MqttCodec::AppendString(std::vector<uint8_t>& out, const char* s) {
        const size_t n = std::strlen(s);
        out.push_back(static_cast<uint8_t>(n >> 8));
        out.push_back(static_cast<uint8_t>(n));
        out.insert(out.end(), reinterpret_cast<const uint8_t*>(s),
                reinterpret_cast<const uint8_t*>(s) + n);
    }

    /// @brief 根据当前类型算可变头总长（字节数），结果写入 var_need_
    /// @note 各类型长度来源于 MQTT 3.1.1 固定布局：
    ///       CONNECT=协议名(6)+level(1)+flags(1)+keepalive(2)=10；
    ///       CONNACK=flags(1)+return_code(1)=2；
    ///       SUB/SUBACK/PUBACK 等=packet_id(2)=2；
    ///       PING/DISCONNECT 无可变头=0；
    ///       PUBLISH=topic(2+tlen)+[packet_id(2) if qos>0]，需先读到 2 字节 topic 长度。
    MqttCodec::Result MqttCodec::PrepareVarHeader() {
        size_t var_len = 0;
        switch (type_) {
          case MQTT_CONNECT:     var_len = 10; break;
          case MQTT_CONNACK:     var_len = 2;  break;
          case MQTT_SUBSCRIBE:
          case MQTT_UNSUBSCRIBE:
          case MQTT_SUBACK:
          case MQTT_UNSUBACK:
          case MQTT_PUBACK:
          case MQTT_PUBREC:
          case MQTT_PUBREL:
          case MQTT_PUBCOMP:     var_len = 2;  break;
          case MQTT_PINGREQ:
          case MQTT_PINGRESP:
          case MQTT_DISCONNECT:  var_len = 0;  break;
          case MQTT_PUBLISH: {
                if (var_buf_.size() < 2) return Result::kNeedMore;   // topic 长度还没到
                const size_t tlen = static_cast<size_t>((var_buf_[0] << 8) | var_buf_[1]);
                const uint8_t qos = (flags_ >> 1) & 0x03;
                var_len = 2 + tlen + (qos > 0 ? 2 : 0);
                break;
          }
          default: return Result::kError;
        }
        var_need_ = var_len;
        return Result::kOk;
    }

    /// @brief 一包收齐后复位解析进度（保留报文字段供调用方读走）
    void MqttCodec::FinishPacket() {
        stage_          = Stage::kFixed;
        fixed_decoded_  = false;
        vheader_decoded_    = false;
        vheader_enough_  = false;
        len_value_      = 0;
        len_mul_        = 1;
        len_bytes_      = 0;
        var_need_       = 0;
        payload_need_   = 0;
        var_buf_.clear();
        // 不清 payload_ / payload_got_ / var_header_ / type_ / flags_ / remain_length_
        // 下一包读到首字节时才清，保证 kOk 后调用方能读走结果（含 BodySize()）。
    }

    /// @brief 就地消费 data 推进状态机（不缓存整块输入，只保留必要进度）
    /// @note 一次调用可跨多阶段，直到解出整包（kOk）或数据不够（kNeedMore/kHeaderReady）。
    ///       off 返回实际消费到的位置：kOk 时停在包尾，其余情况停在 data 末尾。
    MqttCodec::Result MqttCodec::Parse(const uint8_t* data, size_t len, size_t& off)
    {
        off = 0;
        while (off < len) {
            // 阶段 1：固定头（首字节 + 剩余长度变长整数）
            if (stage_ == Stage::kFixed) {
                if (!fixed_decoded_) {
                    const uint8_t first = data[off ++];
                    const uint8_t type_bits = first >> 4;
                    flags_ = first & 0x0f;
                    if (type_bits == 0 || type_bits > 15) return Result::kError;
                    type_ = static_cast<PacketType>(type_bits);
                    fixed_decoded_ = true;

                    // 后续阶段准备
                    vheader_decoded_ = false;
                    vheader_enough_  = false;
                    len_value_      = 0;
                    len_mul_        = 1;
                    len_bytes_      = 0;
                    payload_got_    = 0;
                    var_need_       = 0;        // 无可变头报文的长度直接就绪
                    var_buf_.clear();
                    payload_.clear();           // 新包开始，清掉上一包 payload
                }

                // 变长长度计算
                while (off < len && len_bytes_ < 4) {
                    const uint8_t d = data[off ++];
                    len_bytes_ ++;
                    len_value_ += static_cast<uint32_t>(d & 0x7f) * len_mul_;
                    if (!(d & 0x80)) {
                        remain_length_ = len_value_;
                        stage_ = Stage::kVarHeader;
                        break;
                    }
                    if (len_bytes_ == 4) return Result::kError;         // 第 4 字节仍有续位 -> 非法
                    len_mul_ *= 128;
                }
                if (off >= len && stage_ == Stage::kFixed) return Result::kNeedMore;
            }

            // 阶段 2：可变头（缓存到 var_need_ 再解）
            if (stage_ == Stage::kVarHeader) {
                if (!vheader_enough_) {
                    const Result pr = PrepareVarHeader();
                    if (pr == Result::kError) return Result::kError;
                    if (pr == Result::kNeedMore) {
                        const size_t want = 2 - std::min<size_t>(var_buf_.size(), 2);
                        const size_t take = std::min(want, len - off);
                        if (take) {
                            var_buf_.insert(var_buf_.end(), data + off, data + off + take);
                            off += take;
                        }
                        if (var_buf_.size() < 2) return Result::kNeedMore;
                        if (PrepareVarHeader() == Result::kError) return Result::kError;
                    }
                    vheader_enough_ = true;
                    if (var_need_ > remain_length_) return Result::kError;  // 可变头超过剩余长度
                    payload_need_ = remain_length_ - var_need_;
                }

                // 同样夹紧：正常流程 size<=need，但防御无符号下溢
                const size_t want = var_need_ - std::min(var_buf_.size(), var_need_);
                const size_t take = std::min(want, len - off);
                if (take) {
                    var_buf_.insert(var_buf_.end(), data + off, data + off + take);
                    off += take;
                }
                if (var_buf_.size() < var_need_) return Result::kNeedMore;

                size_t pos = 0;
                if (!DecodeVarHeader(var_buf_.data(), var_need_, pos)) return Result::kError;
                var_header_.len = var_need_;
                vheader_decoded_ = true;
                stage_ = Stage::kPayload;
                // 可变头一到齐就预分配 payload 到最终长度
                if (payload_need_ > payload_.size()) payload_.resize(payload_need_);
            }

            // 阶段 3：payload（写入预分配缓冲的尾部，got 游标推进）
            if (stage_ == Stage::kPayload) {
                const size_t want = payload_need_ - payload_got_;
                const size_t take = std::min(want, len - off);
                if (take > 0) {
                    // payload_ 已 resize 到 payload_need_，直接写 [got, got+take) 区间。
                    std::memcpy(payload_.data() + payload_got_, data + off, take);
                    payload_got_ += take;
                    off += take;
                }
                if (payload_got_ < payload_need_) return Result::kHeaderReady;
                FinishPacket();
                return Result::kOk;
            }
        }
        // data 恰好在可变头末尾用尽且 payload 未齐时，头已可交付
        return vheader_decoded_ ? Result::kHeaderReady : Result::kNeedMore;
    }

    /// @brief 流式喂入新数据并就地解析；返回本轮达到的状态
    /// @note data 只被消费一次：本包解完后若 data 还有后续报文字节，暂存 pending_，
    ///       由 Decode() 取出；已用于解析的字节直接丢弃，只缓存必要部分。
    MqttCodec::Result MqttCodec::Feed(const uint8_t* data, size_t len) 
    {
        if (data == nullptr || len == 0) return Result::kNeedMore;

        // 上一片遗留的半包状态（长度标量/var_buf_/payload_）天然保存在成员里，
        // 直接把本片 data 续着解析即可，无需重喂任何旧字节。
        size_t off = 0;
        const Result r = Parse(data, len, off);
        // 只保留"本包解完后还没轮到"的后续字节，且必须来自本片 data。
        if (r == Result::kOk && off < len) {
            pending_.assign(data + off, data + len);
        }
        return r;
    }

    /// @brief 不喂新数据，继续解析 pending_ 中的后续报文（粘包场景）
    MqttCodec::Result MqttCodec::Decode() {
        if (pending_.empty()) return Result::kNeedMore;
        const uint8_t* p = pending_.data();
        const size_t n = pending_.size();
        size_t off = 0;
        const Result r = Parse(p, n, off);
        if (off > 0) {
            if (off < n) {
                std::memmove(pending_.data(), pending_.data() + off, n - off);
            }
            pending_.resize(n - off);
        }
        return r;
    }
    /// @brief 解码可变长度
    /// @return 解码是否成功
    bool MqttCodec::DecodeVarHeader(const uint8_t* data, size_t end, size_t& pos) 
    { 
        // end = 可变头结束的绝对下标；need() 判断剩余是否够读 n 字节
        const auto need = [&](size_t n) { return n <= (end - pos); };
        
        // 用 emplace<T> 原地构造并切换 variant 类型：既避免临时对象拷贝，
        // 也不会像 std::get<T>() 那样在类型不符时抛 bad_variant_access（异常关闭会 abort）。
        switch (type_)
        {
          case MQTT_CONNECT: {
            if (!need(10)) return false;
            auto& h = var_header_.header.emplace<ConnectHeader>();
            std::memcpy(h.protocol_name, data + pos, 6);
            pos += 6;
            h.protocol_level = data[pos++];
            h.flags_          = data[pos++];
            h.keep_alive     = static_cast<uint16_t>((data[pos] << 8) | data[pos + 1]);
            pos += 2;
            return true;
          }
          case MQTT_CONNACK: {
            if (!need(2)) return false;
            auto& h = var_header_.header.emplace<ConnackHeader>();
            h.flags_       = data[pos++];
            h.return_code = data[pos++];
            return true;
          }
          case MQTT_PUBLISH: {
            if (!need(2)) return false;
            const uint16_t tlen = static_cast<uint16_t>((data[pos] << 8) | data[pos + 1]);
            pos += 2;
            if (!need(tlen)) return false;
            std::string topic(reinterpret_cast<const char*>(data + pos), tlen);
            pos += tlen;

            const uint8_t qos = (flags_ >> 1) & 0x03;
            if (qos > 0) {
                if (!need(2)) return false;
                const uint16_t pid = static_cast<uint16_t>((data[pos] << 8) | data[pos + 1]);
                pos += 2;
                auto& h = var_header_.header.emplace<PublishQos12Header>();
                h.topic_name_len = tlen;
                h.packet_id      = pid;
                h.topic_name     = std::move(topic);
            } else {
                auto& h = var_header_.header.emplace<PublishQos0Header>();
                h.topic_name_len = tlen;
                h.topic_name     = std::move(topic);
            }
            return true;
          }
          case MQTT_SUBSCRIBE:
          case MQTT_UNSUBSCRIBE:
          case MQTT_SUBACK:
          case MQTT_UNSUBACK:
          case MQTT_PUBACK:
          case MQTT_PUBREC:
          case MQTT_PUBREL:
          case MQTT_PUBCOMP: {
            if (!need(2)) return false;
            auto& h = var_header_.header.emplace<Sub_UnSubHeader>();
            h.packet_id = static_cast<uint16_t>((data[pos] << 8) | data[pos + 1]);
            pos += 2;
            return true;
          }
          case MQTT_PINGREQ:
          case MQTT_PINGRESP:
          case MQTT_DISCONNECT:
            return true;   // 无可变头、无 payload_
          default:
            return false;  // AUTH / 保留类型不支持
        }
    }

    /// @brief 把解出的可变头追加到 out
    /// @note 用 holds_alternative 先校验 variant 实际类型再 get，避免类型不符抛异常
    ///       （本工程关闭 C++ 异常，抛异常会直接 abort）。
    bool MqttCodec::EncodeVarHeader(std::vector<uint8_t>& out) const {
        switch (type_) {
        case MQTT_CONNECT: {
            if (!std::holds_alternative<ConnectHeader>(var_header_.header)) return false;
            const auto& h = std::get<ConnectHeader>(var_header_.header);
            out.insert(out.end(), h.protocol_name, h.protocol_name + 6);
            out.push_back(h.protocol_level);
            out.push_back(h.flags_);
            out.push_back(static_cast<uint8_t>(h.keep_alive >> 8));
            out.push_back(static_cast<uint8_t>(h.keep_alive));
            return true;
        }
        case MQTT_CONNACK: {
            if (!std::holds_alternative<ConnackHeader>(var_header_.header)) return false;
            const auto& h = std::get<ConnackHeader>(var_header_.header);
            out.push_back(h.flags_);
            out.push_back(h.return_code);
            return true;
        }
        case MQTT_PUBLISH: {
            const uint8_t qos = (flags_ >> 1) & 0x03;
            if (qos == 0) {
                if (!std::holds_alternative<PublishQos0Header>(var_header_.header)) return false;
                const auto& h = std::get<PublishQos0Header>(var_header_.header);
                out.push_back(static_cast<uint8_t>(h.topic_name_len >> 8));
                out.push_back(static_cast<uint8_t>(h.topic_name_len));
                out.insert(out.end(), h.topic_name.begin(), h.topic_name.end());
            } else {
                if (!std::holds_alternative<PublishQos12Header>(var_header_.header)) return false;
                const auto& h = std::get<PublishQos12Header>(var_header_.header);
                out.push_back(static_cast<uint8_t>(h.topic_name_len >> 8));
                out.push_back(static_cast<uint8_t>(h.topic_name_len));
                out.insert(out.end(), h.topic_name.begin(), h.topic_name.end());
                out.push_back(static_cast<uint8_t>(h.packet_id >> 8));
                out.push_back(static_cast<uint8_t>(h.packet_id));
            }
            return true;
        }
        case MQTT_SUBSCRIBE:
        case MQTT_UNSUBSCRIBE:
        case MQTT_SUBACK:
        case MQTT_UNSUBACK:
        case MQTT_PUBACK:
        case MQTT_PUBREC:
        case MQTT_PUBREL:
        case MQTT_PUBCOMP: {
            if (!std::holds_alternative<Sub_UnSubHeader>(var_header_.header)) return false;
            const auto& h = std::get<Sub_UnSubHeader>(var_header_.header);
            out.push_back(static_cast<uint8_t>(h.packet_id >> 8));
            out.push_back(static_cast<uint8_t>(h.packet_id));
            return true;
        }
        case MQTT_PINGREQ:
        case MQTT_PINGRESP:
        case MQTT_DISCONNECT:
            return true;   // 无可变头
        default:
            return false;
        }
    }

    /// @brief 组包：固定头(1字节) + 剩余长度(变长) + 可变头 + payload
    /// @note 先编码可变头到临时 body，用其真实大小生成剩余长度——不信任手填的
    ///       var_header_.len，避免字段改动后长度对不上发出错包。
    bool MqttCodec::Encode(std::vector<uint8_t>& out) const {
        const size_t rollback = out.size();
        out.push_back(static_cast<uint8_t>((static_cast<uint8_t>(type_) << 4) | (flags_ & 0x0f)));

        // 先编码可变头到临时缓冲，得到准确长度（不信任 var_header_.len 手填值）
        std::vector<uint8_t> body;
        if (!EncodeVarHeader(body)) {
            out.resize(rollback);
            return false;
        }
        body.insert(body.end(), payload_.begin(), payload_.end());

        uint8_t len_buf[4]{};
        const size_t n = EncodeLength(static_cast<uint32_t>(body.size()), len_buf);
        out.insert(out.end(), len_buf, len_buf + n);
        out.insert(out.end(), body.begin(), body.end());
        return true;
    }

    /// @brief 构造 CONNECT；payload 依次写入 client_id、[遗嘱主题、遗嘱消息]、[username]、[password]
    /// @param clean_session true=清除会话；username/password 为 nullptr 时不写对应字段与标志位
    /// @param will_topic 非空时启用遗嘱：置 WILL 标志并写 will topic/message；will_msg 为 nullptr 时写空消息
    void MqttCodec::MakeConnect(const char* client_id, uint16_t keep_alive, bool clean_session,
                                const char* username, const char* password,
                                const char* will_topic, const void* will_msg,
                                size_t will_len, uint8_t will_qos, bool will_retain) {
        type_  = MQTT_CONNECT;
        flags_ = 0;

        const bool has_will = will_topic && will_topic[0] != '\0';

        ConnectHeader h{};
        h.protocol_name[0] = 0;
        h.protocol_name[1] = 4;
        h.protocol_name[2] = 'M';
        h.protocol_name[3] = 'Q';
        h.protocol_name[4] = 'T';
        h.protocol_name[5] = 'T';
        h.protocol_level = 4;   // MQTT 3.1.1
        h.flags_ = clean_session ? MQTT_CF_CLEAN_SESSION : 0;
        if (has_will) {
            h.flags_ |= MQTT_CF_WILL_FLAG;
            // bit3-4 是 2 位 QoS 字段：01=QoS1，10=QoS2；QoS0 不置位
            if (will_qos == 1) h.flags_ |= MQTT_CF_WILL_QOS1;
            else if (will_qos == 2) h.flags_ |= MQTT_CF_WILL_QOS2;
            if (will_retain) h.flags_ |= MQTT_CF_WILL_RETAIN;
        }
        if (username) h.flags_ |= MQTT_CF_USERNAME;
        if (password) h.flags_ |= MQTT_CF_PASSWORD;
        h.keep_alive = keep_alive;
        var_header_.header = h;
        var_header_.len = 10;

        payload_.clear();
        AppendString(payload_, client_id ? client_id : "");
        if (has_will) {
            AppendString(payload_, will_topic);
            // 遗嘱消息是"UTF-8 编码的字符串"但按二进制长度前缀写，允许含 0 字节
            const uint16_t n = will_msg ? static_cast<uint16_t>(std::min<size_t>(will_len, 0xffff)) : 0;
            payload_.push_back(static_cast<uint8_t>(n >> 8));
            payload_.push_back(static_cast<uint8_t>(n));
            if (n && will_msg) {
                const uint8_t* p = static_cast<const uint8_t*>(will_msg);
                payload_.insert(payload_.end(), p, p + n);
            }
        }
        if (username) AppendString(payload_, username);
        if (password) AppendString(payload_, password);
    }

    /// @brief 构造 PUBLISH；qos 0/1/2，qos>0 时必须给 packet_id
    /// @param body 负载二进制数据（可为 nullptr，此时 body_len 应为 0）
    void MqttCodec::MakePublish(uint8_t qos, const char* topic, const void* body, size_t body_len, uint16_t packet_id, bool retain) {
        type_  = MQTT_PUBLISH;
        flags_ = static_cast<uint8_t>(((qos & 0x03) << 1) | (retain ? 0x01 : 0));

        const uint16_t tlen = static_cast<uint16_t>(std::strlen(topic));
        if (qos == 0) {
            PublishQos0Header h{};
            h.topic_name_len = tlen;
            h.topic_name     = topic;
            var_header_.header = h;
            var_header_.len = static_cast<size_t>(2) + tlen;
        } else {
            PublishQos12Header h{};
            h.topic_name_len = tlen;
            h.packet_id      = packet_id;
            h.topic_name     = topic;
            var_header_.header = h;
            var_header_.len = static_cast<size_t>(4) + tlen;
        }
        payload_.clear();
        if (body && body_len) {
            const uint8_t* p = static_cast<const uint8_t*>(body);
            payload_.assign(p, p + body_len);
        }
    }

    /// @brief 构造 SUBSCRIBE：可变头 packet_id，payload = topic + 1 字节 qos
    void MqttCodec::MakeSubscribe(uint16_t packet_id, const char* topic, uint8_t qos) {
        type_  = MQTT_SUBSCRIBE;
        flags_ = 0x02;   // SUBSCRIBE 固定头低 4 位必须是 0010

        Sub_UnSubHeader h{};
        h.packet_id = packet_id;
        var_header_.header = h;
        var_header_.len = 2;

        payload_.clear();
        AppendString(payload_, topic);
        payload_.push_back(qos & 0x03);
    }
    /// @brief 构造 UNSUBSCRIBE：固定头 0xA2（type10 flags2），可变头 packet_id，payload=topic
    /// @note 与 SUBSCRIBE 结构相同，唯一区别是 payload 里不带 1 字节 qos。
    void MqttCodec::MakeUnsubscribe(uint16_t packet_id, const char* topic) {
        type_  = MQTT_UNSUBSCRIBE;
        flags_ = 0x02;   // UNSUBSCRIBE 固定头低 4 位必须是 0010

        Sub_UnSubHeader h{};
        h.packet_id = packet_id;
        var_header_.header = h;
        var_header_.len = 2;

        payload_.clear();
        AppendString(payload_, topic);
    }

    /// @brief 构造仅含 packet_id 的确认报文
    void MqttCodec::MakeAckPacket(PacketType type, uint16_t packet_id, uint8_t flags) {
        type_  = type;
        flags_ = flags;
        Sub_UnSubHeader h{};
        h.packet_id = packet_id;
        var_header_.header = h;
        var_header_.len = 2;
        payload_.clear();
    }

    void MqttCodec::MakePuback(uint16_t packet_id)  { MakeAckPacket(MQTT_PUBACK,  packet_id, 0); }
    void MqttCodec::MakePubrec(uint16_t packet_id)  { MakeAckPacket(MQTT_PUBREC,  packet_id, 0); }
    // PUBREL 是唯一 flags 非 0 的确认报文：MQTT 3.1.1 规定其固定头低 4 位必须是 0010
    void MqttCodec::MakePubrel(uint16_t packet_id)  { MakeAckPacket(MQTT_PUBREL,  packet_id, 0x02); }
    void MqttCodec::MakePubcomp(uint16_t packet_id) { MakeAckPacket(MQTT_PUBCOMP, packet_id, 0); }

} // namespace my
