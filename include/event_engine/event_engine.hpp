#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>

#include "event_engine/processor.hpp"

namespace event_engine {

struct EngineConfig {
    // Zero selects std::thread::hardware_concurrency(), with a minimum of one.
    std::size_t worker_count{0};
    std::size_t queue_capacity{65'536};
    std::size_t max_event_size_bytes{1'048'576};
    std::chrono::milliseconds max_event_age{30'000};
    std::chrono::milliseconds future_tolerance{1'000};
    std::chrono::milliseconds dedup_retention{600'000};
};

enum class SubmissionCode {
    accepted,
    malformed,
    invalid_payload,
    duplicate,
    delayed,
    future_timestamp,
    queue_full,
    stopped,
};

[[nodiscard]] std::string_view to_string(SubmissionCode code) noexcept;

struct SubmissionResult {
    SubmissionCode code{SubmissionCode::malformed};
    std::string message;

    [[nodiscard]] bool accepted() const noexcept { return code == SubmissionCode::accepted; }
};

struct TypeAggregate {
    std::uint64_t count{0};
    double sum{0.0};
};

struct AggregationSnapshot {
    std::uint64_t count{0};
    double sum{0.0};
    std::unordered_map<std::string, TypeAggregate> by_type;
};

struct MetricsSnapshot {
    std::uint64_t submitted{0};
    std::uint64_t accepted{0};
    std::uint64_t malformed{0};
    std::uint64_t invalid_payload{0};
    std::uint64_t duplicates{0};
    std::uint64_t delayed{0};
    std::uint64_t future_timestamps{0};
    std::uint64_t queue_full{0};
    std::uint64_t stopped{0};
    std::uint64_t processed{0};
    std::uint64_t processing_failed{0};
    double average_processing_latency_ms{0.0};
    double max_processing_latency_ms{0.0};
};

class EventEngine {
public:
    using Clock = std::function<std::chrono::system_clock::time_point()>;

    explicit EventEngine(
        std::shared_ptr<IEventProcessor> processor,
        EngineConfig config = {},
        Clock clock = {});
    ~EventEngine();

    EventEngine(const EventEngine&) = delete;
    EventEngine& operator=(const EventEngine&) = delete;
    EventEngine(EventEngine&&) = delete;
    EventEngine& operator=(EventEngine&&) = delete;

    [[nodiscard]] SubmissionResult submit_json(std::string_view json);

    // Waits until every accepted event has completed, without stopping submissions.
    void wait_until_idle();

    // Stops admission, drains accepted work, joins workers, and is safe to call repeatedly.
    void shutdown();

    [[nodiscard]] AggregationSnapshot aggregation() const;
    [[nodiscard]] MetricsSnapshot metrics() const;

private:
    class Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace event_engine
