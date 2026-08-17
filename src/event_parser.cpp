#include "event_engine/event_parser.hpp"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <exception>
#include <string>

namespace event_engine {
namespace {

[[nodiscard]] bool blank(const std::string& value) {
    return value.empty() || std::all_of(value.begin(), value.end(), [](unsigned char character) {
        return std::isspace(character) != 0;
    });
}

[[nodiscard]] ParseResult error(std::string message) {
    return {.event = std::nullopt, .error = std::move(message)};
}

}  // namespace

ParseResult EventParser::parse(std::string_view input) {
    try {
        const auto document = nlohmann::json::parse(input.begin(), input.end());
        if (!document.is_object()) {
            return error("event must be a JSON object");
        }
        if (!document.contains("id") || !document["id"].is_string()) {
            return error("id must be a string");
        }
        if (!document.contains("type") || !document["type"].is_string()) {
            return error("type must be a string");
        }
        if (!document.contains("timestamp_ms") ||
            !(document["timestamp_ms"].is_number_integer() || document["timestamp_ms"].is_number_unsigned())) {
            return error("timestamp_ms must be an integer Unix timestamp in milliseconds");
        }
        if (!document.contains("payload") || !document["payload"].is_object()) {
            return error("payload must be a JSON object");
        }

        auto id = document["id"].get<std::string>();
        auto type = document["type"].get<std::string>();
        if (blank(id) || id.size() > max_id_length) {
            return error("id must contain 1 to 128 non-blank characters");
        }
        if (blank(type) || type.size() > max_type_length) {
            return error("type must contain 1 to 64 non-blank characters");
        }

        const auto timestamp_ms = document["timestamp_ms"].get<std::int64_t>();
        if (timestamp_ms < 0) {
            return error("timestamp_ms cannot be negative");
        }
        const auto maximum_timestamp_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                              std::chrono::system_clock::time_point::max().time_since_epoch())
                                              .count();
        if (timestamp_ms > maximum_timestamp_ms) {
            return error("timestamp_ms is outside the system clock range");
        }

        Event event{
            .id = std::move(id),
            .type = std::move(type),
            .timestamp = std::chrono::system_clock::time_point{std::chrono::milliseconds{timestamp_ms}},
            .payload = document["payload"],
            .accepted_at = {},
        };
        return {.event = std::move(event), .error = {}};
    } catch (const nlohmann::json::parse_error& exception) {
        return error(std::string{"invalid JSON: "} + exception.what());
    } catch (const std::exception& exception) {
        return error(std::string{"invalid event: "} + exception.what());
    }
}

}  // namespace event_engine
