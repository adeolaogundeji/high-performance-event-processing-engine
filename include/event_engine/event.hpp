#pragma once

#include <chrono>
#include <string>

#include <nlohmann/json.hpp>

namespace event_engine {

struct Event {
    std::string id;
    std::string type;
    std::chrono::system_clock::time_point timestamp;
    nlohmann::json payload;
    std::chrono::steady_clock::time_point accepted_at;
};

}  // namespace event_engine
