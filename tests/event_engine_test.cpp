#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include "event_engine/event_engine.hpp"
#include "event_engine/processor.hpp"

namespace event_engine {
namespace {

using namespace std::chrono_literals;

constexpr std::int64_t now_ms = 2'000'000;

[[nodiscard]] std::string make_event(
    std::string id,
    double value = 1.0,
    std::int64_t timestamp = now_ms,
    std::string type = "test") {
    return nlohmann::json{
        {"id", std::move(id)},
        {"type", std::move(type)},
        {"timestamp_ms", timestamp},
        {"payload", {{"value", value}}},
    }.dump();
}

[[nodiscard]] EventEngine make_engine(
    std::shared_ptr<IEventProcessor> processor,
    EngineConfig config = {}) {
    return EventEngine{
        std::move(processor),
        config,
        [] { return std::chrono::system_clock::time_point{std::chrono::milliseconds{now_ms}}; },
    };
}

TEST(EventEngineTest, ProcessesAndAggregatesAcceptedEventsByType) {
    EngineConfig config;
    config.worker_count = 4;
    auto engine = make_engine(std::make_shared<SumProcessor>(), config);

    ASSERT_TRUE(engine.submit_json(make_event("one", 10.5, now_ms, "payment")).accepted());
    ASSERT_TRUE(engine.submit_json(make_event("two", 4.5, now_ms, "payment")).accepted());
    ASSERT_TRUE(engine.submit_json(make_event("three", 2.0, now_ms, "refund")).accepted());
    engine.wait_until_idle();

    const auto aggregate = engine.aggregation();
    EXPECT_EQ(aggregate.count, 3);
    EXPECT_DOUBLE_EQ(aggregate.sum, 17.0);
    ASSERT_TRUE(aggregate.by_type.contains("payment"));
    EXPECT_EQ(aggregate.by_type.at("payment").count, 2);
    EXPECT_DOUBLE_EQ(aggregate.by_type.at("payment").sum, 15.0);
}

TEST(EventEngineTest, RejectsBadDuplicateDelayedFutureAndInvalidPayloadEvents) {
    EngineConfig config;
    config.worker_count = 2;
    config.max_event_age = 1'000ms;
    config.future_tolerance = 100ms;
    auto engine = make_engine(std::make_shared<SumProcessor>(), config);

    EXPECT_EQ(engine.submit_json("not json").code, SubmissionCode::malformed);
    EXPECT_EQ(
        engine.submit_json(R"({"id":"bad","type":"test","timestamp_ms":2000000,"payload":{}})").code,
        SubmissionCode::invalid_payload);
    ASSERT_EQ(engine.submit_json(make_event("accepted")).code, SubmissionCode::accepted);
    EXPECT_EQ(engine.submit_json(make_event("accepted")).code, SubmissionCode::duplicate);
    EXPECT_EQ(engine.submit_json(make_event("old", 1.0, now_ms - 1'001)).code, SubmissionCode::delayed);
    EXPECT_EQ(engine.submit_json(make_event("future", 1.0, now_ms + 101)).code, SubmissionCode::future_timestamp);
    engine.shutdown();

    const auto metrics = engine.metrics();
    EXPECT_EQ(metrics.submitted, 6);
    EXPECT_EQ(metrics.accepted, 1);
    EXPECT_EQ(metrics.malformed, 1);
    EXPECT_EQ(metrics.invalid_payload, 1);
    EXPECT_EQ(metrics.duplicates, 1);
    EXPECT_EQ(metrics.delayed, 1);
    EXPECT_EQ(metrics.future_timestamps, 1);
    EXPECT_EQ(engine.aggregation().count, 1);
}

TEST(EventEngineTest, HandlesConcurrentProducersWithoutLosingEvents) {
    EngineConfig config;
    config.worker_count = 4;
    config.queue_capacity = 4'096;
    auto engine = make_engine(std::make_shared<SumProcessor>(), config);
    constexpr std::size_t producer_count = 4;
    constexpr std::size_t events_per_producer = 250;
    std::atomic<std::size_t> rejected{0};
    std::vector<std::thread> producers;

    for (std::size_t producer = 0; producer < producer_count; ++producer) {
        producers.emplace_back([producer, &engine, &rejected] {
            for (std::size_t index = 0; index < events_per_producer; ++index) {
                const auto id = std::to_string(producer) + "-" + std::to_string(index);
                if (!engine.submit_json(make_event(id, 1.0)).accepted()) {
                    rejected.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }
    for (auto& producer : producers) {
        producer.join();
    }
    engine.shutdown();

    EXPECT_EQ(rejected.load(), 0);
    EXPECT_EQ(engine.aggregation().count, producer_count * events_per_producer);
    EXPECT_DOUBLE_EQ(engine.aggregation().sum, 1'000.0);
}

class BlockingProcessor final : public IEventProcessor {
public:
    [[nodiscard]] std::optional<std::string> validate(const Event&) const override {
        return std::nullopt;
    }

    [[nodiscard]] ProcessingResult process(const Event&) override {
        std::unique_lock lock(mutex_);
        started_ = true;
        started_cv_.notify_all();
        release_cv_.wait(lock, [this] { return released_; });
        return {.value = 1.0};
    }

    void wait_until_started() {
        std::unique_lock lock(mutex_);
        started_cv_.wait(lock, [this] { return started_; });
    }

    void release() {
        {
            std::lock_guard lock(mutex_);
            released_ = true;
        }
        release_cv_.notify_all();
    }

private:
    std::mutex mutex_;
    std::condition_variable started_cv_;
    std::condition_variable release_cv_;
    bool started_{false};
    bool released_{false};
};

TEST(EventEngineTest, AppliesBoundedQueueBackpressureAndRollsBackDeduplication) {
    auto processor = std::make_shared<BlockingProcessor>();
    EngineConfig config;
    config.worker_count = 1;
    config.queue_capacity = 1;
    auto engine = make_engine(processor, config);

    ASSERT_TRUE(engine.submit_json(make_event("active")).accepted());
    processor->wait_until_started();
    ASSERT_TRUE(engine.submit_json(make_event("queued")).accepted());
    EXPECT_EQ(engine.submit_json(make_event("retry")).code, SubmissionCode::queue_full);
    EXPECT_EQ(engine.submit_json(make_event("retry")).code, SubmissionCode::queue_full);

    processor->release();
    engine.shutdown();
    EXPECT_EQ(engine.aggregation().count, 2);
    EXPECT_EQ(engine.metrics().queue_full, 2);
}

class ThrowingProcessor final : public IEventProcessor {
public:
    [[nodiscard]] std::optional<std::string> validate(const Event&) const override {
        return std::nullopt;
    }

    [[nodiscard]] ProcessingResult process(const Event&) override {
        throw std::runtime_error("intentional failure");
    }
};

TEST(EventEngineTest, ContainsProcessorFailuresAndContinuesDraining) {
    auto engine = make_engine(std::make_shared<ThrowingProcessor>());
    ASSERT_TRUE(engine.submit_json(make_event("one")).accepted());
    ASSERT_TRUE(engine.submit_json(make_event("two")).accepted());
    engine.shutdown();

    EXPECT_EQ(engine.aggregation().count, 0);
    EXPECT_EQ(engine.metrics().processing_failed, 2);
    EXPECT_EQ(engine.metrics().processed, 0);
}

TEST(EventEngineTest, ShutdownDrainsAcceptedEventsAndRejectsNewOnes) {
    auto engine = make_engine(std::make_shared<SumProcessor>());
    ASSERT_TRUE(engine.submit_json(make_event("one", 3.0)).accepted());
    engine.shutdown();
    engine.shutdown();

    EXPECT_EQ(engine.aggregation().count, 1);
    EXPECT_EQ(engine.submit_json(make_event("two")).code, SubmissionCode::stopped);
    EXPECT_EQ(engine.metrics().stopped, 1);
}

TEST(EventEngineTest, RejectsInvalidConfigurationAndNullProcessor) {
    EngineConfig config;
    config.queue_capacity = 0;
    EXPECT_THROW(make_engine(std::make_shared<SumProcessor>(), config), std::invalid_argument);
    EXPECT_THROW(make_engine(nullptr), std::invalid_argument);
}

TEST(EventEngineTest, RejectsEventsOverTheConfiguredSizeLimitBeforeParsing) {
    EngineConfig config;
    config.max_event_size_bytes = 8;
    auto engine = make_engine(std::make_shared<SumProcessor>(), config);

    const auto result = engine.submit_json(make_event("too-large"));
    EXPECT_EQ(result.code, SubmissionCode::malformed);
    EXPECT_EQ(engine.metrics().malformed, 1);
    EXPECT_EQ(engine.metrics().accepted, 0);
}

}  // namespace
}  // namespace event_engine
