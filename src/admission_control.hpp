#pragma once

#include <chrono>
#include <deque>
#include <functional>
#include <string>
#include <unordered_map>
#include <utility>

#include "event_engine/event.hpp"
#include "event_engine/event_engine.hpp"

namespace event_engine::detail {

class AdmissionControl {
public:
    using Clock = std::function<std::chrono::system_clock::time_point()>;

    AdmissionControl(EngineConfig config, Clock clock);

    [[nodiscard]] SubmissionResult admit(const Event& event);
    void rollback(const std::string& event_id);

private:
    void prune(std::chrono::system_clock::time_point now);

    EngineConfig config_;
    Clock clock_;
    std::unordered_map<std::string, std::chrono::system_clock::time_point> seen_;
    std::deque<std::pair<std::chrono::system_clock::time_point, std::string>> expirations_;
};

}  // namespace event_engine::detail
