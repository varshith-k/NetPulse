#pragma once

#include <cstdint>
#include <sstream>
#include <string>
#include <vector>

namespace netpulse {

enum class MessageType {
    Join,
    Chat,
    Direct,
    Ack,
    Ping,
    Pong,
    Leave,
    System,
    Unknown
};

struct Message {
    MessageType type = MessageType::Unknown;
    std::uint64_t id = 0;
    std::uint64_t sent_at_ms = 0;
    std::string sender;
    std::string target;
    std::string body;
};

inline std::string message_type_to_string(MessageType type) {
    switch (type) {
        case MessageType::Join: return "JOIN";
        case MessageType::Chat: return "CHAT";
        case MessageType::Direct: return "DIRECT";
        case MessageType::Ack: return "ACK";
        case MessageType::Ping: return "PING";
        case MessageType::Pong: return "PONG";
        case MessageType::Leave: return "LEAVE";
        case MessageType::System: return "SYSTEM";
        default: return "UNKNOWN";
    }
}

inline MessageType message_type_from_string(const std::string& value) {
    if (value == "JOIN") return MessageType::Join;
    if (value == "CHAT") return MessageType::Chat;
    if (value == "DIRECT") return MessageType::Direct;
    if (value == "ACK") return MessageType::Ack;
    if (value == "PING") return MessageType::Ping;
    if (value == "PONG") return MessageType::Pong;
    if (value == "LEAVE") return MessageType::Leave;
    if (value == "SYSTEM") return MessageType::System;
    return MessageType::Unknown;
}

inline std::string escape_field(const std::string& value) {
    std::string out;
    out.reserve(value.size());
    for (char c : value) {
        if (c == '\\' || c == '|') {
            out.push_back('\\');
        }
        if (c == '\n' || c == '\r') {
            out.push_back(' ');
        } else {
            out.push_back(c);
        }
    }
    return out;
}

inline std::string unescape_field(const std::string& value) {
    std::string out;
    out.reserve(value.size());
    bool escaped = false;
    for (char c : value) {
        if (escaped) {
            out.push_back(c);
            escaped = false;
        } else if (c == '\\') {
            escaped = true;
        } else {
            out.push_back(c);
        }
    }
    return out;
}

inline std::string serialize_message(const Message& message) {
    std::ostringstream stream;
    stream << message_type_to_string(message.type) << '|'
           << message.id << '|'
           << message.sent_at_ms << '|'
           << escape_field(message.sender) << '|'
           << escape_field(message.target) << '|'
           << escape_field(message.body);
    return stream.str();
}

inline Message parse_message(const std::string& wire) {
    Message message;
    std::string field;
    std::vector<std::string> fields;
    bool escaped = false;

    for (char c : wire) {
        if (escaped) {
            field.push_back('\\');
            field.push_back(c);
            escaped = false;
        } else if (c == '\\') {
            escaped = true;
        } else if (c == '|') {
            fields.push_back(field);
            field.clear();
        } else {
            field.push_back(c);
        }
    }
    fields.push_back(field);

    if (fields.size() < 6) {
        message.body = wire;
        return message;
    }

    message.type = message_type_from_string(fields[0]);
    message.id = std::stoull(fields[1]);
    message.sent_at_ms = std::stoull(fields[2]);
    message.sender = unescape_field(fields[3]);
    message.target = unescape_field(fields[4]);
    message.body = unescape_field(fields[5]);
    return message;
}

} // namespace netpulse
