#include <algorithm>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <nlohmann/json.hpp>

#include "event_engine/event_engine.hpp"
#include "event_engine/processor.hpp"

namespace {

class CpuWorkProcessor final : public event_engine::IEventProcessor {
public:
    explicit CpuWorkProcessor(std::size_t iterations) : iterations_(iterations) {}

    [[nodiscard]] std::optional<std::string> validate(const event_engine::Event&) const override {
        return std::nullopt;
    }

    [[nodiscard]] event_engine::ProcessingResult process(const event_engine::Event& event) override {
        std::uint64_t state = std::hash<std::string>{}(event.id);
        for (std::size_t index = 0; index < iterations_; ++index) {
            state ^= state << 13U;
            state ^= state >> 7U;
            state ^= state << 17U;
            state += static_cast<std::uint64_t>(index) * 0x9e3779b97f4a7c15ULL;
        }
        return {.value = static_cast<double>(state % 10'000U)};
    }

private:
    std::size_t iterations_;
};

struct BenchmarkResult {
    std::size_t workers;
    double elapsed_ms;
    double events_per_second;
    double average_latency_ms;
    double max_latency_ms;
};

[[nodiscard]] std::size_t parse_argument(const char* text, const char* name) {
    const std::string_view value{text};
    std::size_t parsed = 0;
    const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), parsed);
    if (error != std::errc{} || end != value.data() + value.size() || parsed == 0) {
        throw std::invalid_argument(std::string{name} + " must be a positive integer");
    }
    return parsed;
}

[[nodiscard]] BenchmarkResult run(std::size_t event_count, std::size_t work, std::size_t workers) {
    auto processor = std::make_shared<CpuWorkProcessor>(work);
    event_engine::EngineConfig config;
    config.worker_count = workers;
    config.queue_capacity = event_count + 1;
    config.max_event_age = std::chrono::minutes{5};

    event_engine::EventEngine engine{processor, config};
    const auto timestamp_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                  std::chrono::system_clock::now().time_since_epoch())
                                  .count();

    std::vector<std::string> events;
    events.reserve(event_count);
    for (std::size_t index = 0; index < event_count; ++index) {
        events.push_back(nlohmann::json{
                             {"id", "benchmark-" + std::to_string(workers) + "-" + std::to_string(index)},
                             {"type", "cpu_work"},
                             {"timestamp_ms", timestamp_ms},
                             {"payload", {{"sequence", index}}},
                         }
                             .dump());
    }

    const auto start = std::chrono::steady_clock::now();
    for (const auto& event : events) {
        const auto submission = engine.submit_json(event);
        if (!submission.accepted()) {
            throw std::runtime_error("benchmark submission rejected: " + submission.message);
        }
    }
    engine.shutdown();
    const auto elapsed = std::chrono::steady_clock::now() - start;
    const auto elapsed_ms = std::chrono::duration<double, std::milli>(elapsed).count();
    const auto metrics = engine.metrics();

    return {
        .workers = workers,
        .elapsed_ms = elapsed_ms,
        .events_per_second = static_cast<double>(event_count) / (elapsed_ms / 1'000.0),
        .average_latency_ms = metrics.average_processing_latency_ms,
        .max_latency_ms = metrics.max_processing_latency_ms,
    };
}

[[nodiscard]] nlohmann::json as_json(const BenchmarkResult& result) {
    return {
        {"workers", result.workers},
        {"elapsed_ms", result.elapsed_ms},
        {"events_per_second", result.events_per_second},
        {"average_processing_latency_ms", result.average_latency_ms},
        {"max_processing_latency_ms", result.max_latency_ms},
    };
}

}  // namespace

int main(int argc, char** argv) {
    try {
        const std::size_t event_count = argc > 1 ? parse_argument(argv[1], "event count") : 5'000;
        const std::size_t work = argc > 2 ? parse_argument(argv[2], "work iterations") : 100'000;
        const auto available = std::max(1U, std::thread::hardware_concurrency());
        const std::size_t parallel_workers = std::max<std::size_t>(2, std::min<unsigned int>(available, 8U));

        const auto single = run(event_count, work, 1);
        const auto parallel = run(event_count, work, parallel_workers);
        const auto throughput_speedup = parallel.events_per_second / single.events_per_second;
        const auto latency_reduction = single.average_latency_ms == 0.0
                                           ? 0.0
                                           : 1.0 - (parallel.average_latency_ms / single.average_latency_ms);

        std::cout << nlohmann::json{
                         {"event_count", event_count},
                         {"work_iterations_per_event", work},
                         {"single_thread", as_json(single)},
                         {"multi_thread", as_json(parallel)},
                         {"throughput_speedup", throughput_speedup},
                         {"average_latency_reduction_percent", latency_reduction * 100.0},
                         {"note", "Results depend on CPU quota, load, compiler, and workload."},
                     }
                         .dump(2)
                  << '\n';
        return 0;
    } catch (const std::exception& exception) {
        std::cerr << "benchmark error: " << exception.what() << '\n';
        return 1;
    }
}
