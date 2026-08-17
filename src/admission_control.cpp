#include "admission_control.hpp"

#include <utility>

namespace event_engine::detail {

AdmissionControl::AdmissionControl(EngineConfig config, Clock clock)
    : config_(config), clock_(std::move(clock)) {}

SubmissionResult AdmissionControl::admit(const Event& event) {
    const auto now = clock_();
    prune(now);

    if (event.timestamp > now + config_.future_tolerance) {
        return {
            .code = SubmissionCode::future_timestamp,
            .message = "event timestamp is beyond the configured future tolerance",
        };
    }
    if (now > event.timestamp && now - event.timestamp > config_.max_event_age) {
        return {
            .code = SubmissionCode::delayed,
            .message = "event is older than the configured maximum age",
        };
    }
    if (seen_.contains(event.id)) {
        return {.code = SubmissionCode::duplicate, .message = "event id has already been admitted"};
    }

    const auto expiry = now + config_.dedup_retention;
    seen_.emplace(event.id, expiry);
    expirations_.emplace_back(expiry, event.id);
    return {.code = SubmissionCode::accepted, .message = {}};
}

void AdmissionControl::rollback(const std::string& event_id) {
    seen_.erase(event_id);
}

void AdmissionControl::prune(std::chrono::system_clock::time_point now) {
    while (!expirations_.empty() && expirations_.front().first <= now) {
        const auto& [expiry, id] = expirations_.front();
        const auto found = seen_.find(id);
        if (found != seen_.end() && found->second == expiry) {
            seen_.erase(found);
        }
        expirations_.pop_front();
    }
}

}  // namespace event_engine::detail
