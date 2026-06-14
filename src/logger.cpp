#include "logger.hpp"

#include "net_utils.hpp"

#include <iostream>

namespace netpulse {

Logger::Logger(bool verbose) : verbose_(verbose) {}

void Logger::debug(const std::string& event, const std::string& message) {
    if (verbose_) {
        write(LogLevel::Debug, event, message);
    }
}

void Logger::info(const std::string& event, const std::string& message) {
    write(LogLevel::Info, event, message);
}

void Logger::warn(const std::string& event, const std::string& message) {
    write(LogLevel::Warn, event, message);
}

void Logger::error(const std::string& event, const std::string& message) {
    write(LogLevel::Error, event, message);
}

void Logger::write(LogLevel level, const std::string& event, const std::string& message) {
    const char* label = "INFO";
    if (level == LogLevel::Debug) label = "DEBUG";
    if (level == LogLevel::Warn) label = "WARN";
    if (level == LogLevel::Error) label = "ERROR";

    std::lock_guard<std::mutex> lock(mutex_);
    std::cerr << "{\"ts\":\"" << now_iso8601()
              << "\",\"level\":\"" << label
              << "\",\"event\":\"" << event
              << "\",\"message\":\"" << message
              << "\"}" << std::endl;
}

} // namespace netpulse
