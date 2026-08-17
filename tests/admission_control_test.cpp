#include <chrono>

#include <gtest/gtest.h>

#include "admission_control.hpp"

namespace event_engine::detail {
namespace {

using namespace std::chrono_literals;

TEST(AdmissionControlTest, RejectsDelayedFutureAndDuplicateEvents) {
    auto now = std::chrono::system_clock::time_point{10'000ms};
    EngineConfig config;
    config.max_event_age = 1'000ms;
    config.future_tolerance = 100ms;
    config.dedup_retention = 5'000ms;
    AdmissionControl admission{config, [&now] { return now; }};

    Event event{.id = "one", .type = "test", .timestamp = now, .payload = nlohmann::json::object()};
    EXPECT_EQ(admission.admit(event).code, SubmissionCode::accepted);
    EXPECT_EQ(admission.admit(event).code, SubmissionCode::duplicate);

    event.id = "old";
    event.timestamp = now - 1'001ms;
    EXPECT_EQ(admission.admit(event).code, SubmissionCode::delayed);

    event.id = "future";
    event.timestamp = now + 101ms;
    EXPECT_EQ(admission.admit(event).code, SubmissionCode::future_timestamp);
}

TEST(AdmissionControlTest, AllowsAnIdentifierAfterRetentionExpires) {
    auto now = std::chrono::system_clock::time_point{10'000ms};
    EngineConfig config;
    config.max_event_age = 10'000ms;
    config.dedup_retention = 500ms;
    AdmissionControl admission{config, [&now] { return now; }};
    Event event{.id = "reusable", .type = "test", .timestamp = now, .payload = nlohmann::json::object()};

    ASSERT_EQ(admission.admit(event).code, SubmissionCode::accepted);
    now += 501ms;
    event.timestamp = now;
    EXPECT_EQ(admission.admit(event).code, SubmissionCode::accepted);
}

TEST(AdmissionControlTest, RollbackMakesAnIdentifierAvailableAgain) {
    const auto now = std::chrono::system_clock::time_point{10'000ms};
    EngineConfig config;
    AdmissionControl admission{config, [now] { return now; }};
    Event event{.id = "retry", .type = "test", .timestamp = now, .payload = nlohmann::json::object()};

    ASSERT_EQ(admission.admit(event).code, SubmissionCode::accepted);
    admission.rollback(event.id);
    EXPECT_EQ(admission.admit(event).code, SubmissionCode::accepted);
}

}  // namespace
}  // namespace event_engine::detail
