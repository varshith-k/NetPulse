#pragma once

#include <mutex>
#include <string>

namespace netpulse {

enum class LogLevel {
    Debug,
    Info,
    Warn,
    Error
};

class Logger {
public:
    explicit Logger(bool verbose = false);

    void debug(const std::string& event, const std::string& message);
    void info(const std::string& event, const std::string& message);
    void warn(const std::string& event, const std::string& message);
    void error(const std::string& event, const std::string& message);

private:
    void write(LogLevel level, const std::string& event, const std::string& message);

    bool verbose_;
    std::mutex mutex_;
};

} // namespace netpulse
