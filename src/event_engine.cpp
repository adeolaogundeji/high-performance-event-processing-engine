#include "event_engine/event_engine.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "admission_control.hpp"
#include "bounded_queue.hpp"
#include "event_engine/event_parser.hpp"

namespace event_engine {
namespace {

enum class EngineState { running, stopping, stopped };

[[nodiscard]] EngineConfig normalize(EngineConfig config) {
    if (config.worker_count == 0) {
        config.worker_count = std::max(1U, std::thread::hardware_concurrency());
    }
    if (config.queue_capacity == 0) {
        throw std::invalid_argument("queue_capacity must be greater than zero");
    }
    if (config.max_event_size_bytes == 0) {
        throw std::invalid_argument("max_event_size_bytes must be greater than zero");
    }
    if (config.max_event_age < std::chrono::milliseconds::zero() ||
        config.future_tolerance < std::chrono::milliseconds::zero() ||
        config.dedup_retention <= std::chrono::milliseconds::zero()) {
        throw std::invalid_argument("event time windows must be non-negative and dedup_retention must be positive");
    }
    return config;
}

void update_max(std::atomic<std::uint64_t>& target, std::uint64_t candidate) {
    auto current = target.load(std::memory_order_relaxed);
    while (current < candidate &&
           !target.compare_exchange_weak(current, candidate, std::memory_order_relaxed)) {
    }
}

}  // namespace

class EventEngine::Impl {
public:
    Impl(std::shared_ptr<IEventProcessor> processor, EngineConfig config, Clock clock)
        : processor_(std::move(processor)),
          config_(normalize(config)),
          clock_(clock ? std::move(clock) : Clock{[] { return std::chrono::system_clock::now(); }}),
          admission_(config_, clock_),
          queue_(config_.queue_capacity) {
        if (!processor_) {
            throw std::invalid_argument("processor cannot be null");
        }

        try {
            worker_aggregates_.reserve(config_.worker_count);
            for (std::size_t index = 0; index < config_.worker_count; ++index) {
                worker_aggregates_.push_back(std::make_unique<WorkerAggregate>());
            }
            workers_.reserve(config_.worker_count);
            for (std::size_t index = 0; index < config_.worker_count; ++index) {
                workers_.emplace_back([this, index] { worker_loop(index); });
            }
        } catch (...) {
            queue_.close();
            for (auto& worker : workers_) {
                if (worker.joinable()) {
                    worker.join();
                }
            }
            throw;
        }
    }

    ~Impl() { shutdown(); }

    SubmissionResult submit_json(std::string_view json) {
        submitted_.fetch_add(1, std::memory_order_relaxed);
        if (state_.load(std::memory_order_acquire) != EngineState::running) {
            stopped_.fetch_add(1, std::memory_order_relaxed);
            return {.code = SubmissionCode::stopped, .message = "engine is stopped"};
        }

        if (json.size() > config_.max_event_size_bytes) {
            malformed_.fetch_add(1, std::memory_order_relaxed);
            return {.code = SubmissionCode::malformed, .message = "event exceeds the configured size limit"};
        }

        auto parsed = EventParser::parse(json);
        if (!parsed.ok()) {
            malformed_.fetch_add(1, std::memory_order_relaxed);
            return {.code = SubmissionCode::malformed, .message = std::move(parsed.error)};
        }

        try {
            if (auto validation_error = processor_->validate(*parsed.event)) {
                invalid_payload_.fetch_add(1, std::memory_order_relaxed);
                return {.code = SubmissionCode::invalid_payload, .message = std::move(*validation_error)};
            }
        } catch (const std::exception& exception) {
            invalid_payload_.fetch_add(1, std::memory_order_relaxed);
            return {
                .code = SubmissionCode::invalid_payload,
                .message = std::string{"processor validation failed: "} + exception.what(),
            };
        } catch (...) {
            invalid_payload_.fetch_add(1, std::memory_order_relaxed);
            return {.code = SubmissionCode::invalid_payload, .message = "processor validation failed"};
        }

        std::lock_guard lock(submission_mutex_);
        if (state_.load(std::memory_order_relaxed) != EngineState::running) {
            stopped_.fetch_add(1, std::memory_order_relaxed);
            return {.code = SubmissionCode::stopped, .message = "engine is stopped"};
        }

        auto admission = admission_.admit(*parsed.event);
        if (!admission.accepted()) {
            count_rejection(admission.code);
            return admission;
        }

        parsed.event->accepted_at = std::chrono::steady_clock::now();
        pending_.fetch_add(1, std::memory_order_release);
        const auto id = parsed.event->id;
        if (!queue_.try_push(std::move(*parsed.event))) {
            pending_.fetch_sub(1, std::memory_order_release);
            admission_.rollback(id);
            queue_full_.fetch_add(1, std::memory_order_relaxed);
            return {.code = SubmissionCode::queue_full, .message = "event queue is full"};
        }

        accepted_.fetch_add(1, std::memory_order_relaxed);
        return {.code = SubmissionCode::accepted, .message = {}};
    }

    void wait_until_idle() {
        std::unique_lock lock(idle_mutex_);
        idle_cv_.wait(lock, [this] { return pending_.load(std::memory_order_acquire) == 0; });
    }

    void shutdown() {
        std::lock_guard shutdown_lock(shutdown_mutex_);
        if (state_.load(std::memory_order_acquire) == EngineState::stopped) {
            return;
        }

        {
            std::lock_guard submission_lock(submission_mutex_);
            state_.store(EngineState::stopping, std::memory_order_release);
            queue_.close();
        }

        for (auto& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
        state_.store(EngineState::stopped, std::memory_order_release);
    }

    [[nodiscard]] AggregationSnapshot aggregation() const {
        AggregationSnapshot snapshot;
        for (const auto& worker : worker_aggregates_) {
            std::lock_guard lock(worker->mutex);
            snapshot.count += worker->data.count;
            snapshot.sum += worker->data.sum;
            for (const auto& [type, aggregate] : worker->data.by_type) {
                auto& combined = snapshot.by_type[type];
                combined.count += aggregate.count;
                combined.sum += aggregate.sum;
            }
        }
        return snapshot;
    }

    [[nodiscard]] MetricsSnapshot metrics() const {
        const auto completed = processed_.load(std::memory_order_relaxed) +
                               processing_failed_.load(std::memory_order_relaxed);
        const auto total_latency = total_latency_ns_.load(std::memory_order_relaxed);
        const auto max_latency = max_latency_ns_.load(std::memory_order_relaxed);
        constexpr double nanoseconds_per_millisecond = 1'000'000.0;

        return {
            .submitted = submitted_.load(std::memory_order_relaxed),
            .accepted = accepted_.load(std::memory_order_relaxed),
            .malformed = malformed_.load(std::memory_order_relaxed),
            .invalid_payload = invalid_payload_.load(std::memory_order_relaxed),
            .duplicates = duplicates_.load(std::memory_order_relaxed),
            .delayed = delayed_.load(std::memory_order_relaxed),
            .future_timestamps = future_timestamps_.load(std::memory_order_relaxed),
            .queue_full = queue_full_.load(std::memory_order_relaxed),
            .stopped = stopped_.load(std::memory_order_relaxed),
            .processed = processed_.load(std::memory_order_relaxed),
            .processing_failed = processing_failed_.load(std::memory_order_relaxed),
            .average_processing_latency_ms = completed == 0
                                                 ? 0.0
                                                 : static_cast<double>(total_latency) /
                                                       static_cast<double>(completed) /
                                                       nanoseconds_per_millisecond,
            .max_processing_latency_ms = static_cast<double>(max_latency) / nanoseconds_per_millisecond,
        };
    }

private:
    struct WorkerAggregate {
        mutable std::mutex mutex;
        AggregationSnapshot data;
    };

    void worker_loop(std::size_t worker_index) noexcept {
        while (auto event = queue_.wait_pop()) {
            try {
                const auto result = processor_->process(*event);
                {
                    auto& aggregate = *worker_aggregates_[worker_index];
                    std::lock_guard lock(aggregate.mutex);
                    ++aggregate.data.count;
                    aggregate.data.sum += result.value;
                    auto& type = aggregate.data.by_type[event->type];
                    ++type.count;
                    type.sum += result.value;
                }
                processed_.fetch_add(1, std::memory_order_relaxed);
            } catch (...) {
                processing_failed_.fetch_add(1, std::memory_order_relaxed);
            }

            const auto elapsed = std::chrono::steady_clock::now() - event->accepted_at;
            const auto latency = static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count());
            total_latency_ns_.fetch_add(latency, std::memory_order_relaxed);
            update_max(max_latency_ns_, latency);

            if (pending_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                idle_cv_.notify_all();
            }
        }
    }

    void count_rejection(SubmissionCode code) {
        switch (code) {
            case SubmissionCode::duplicate:
                duplicates_.fetch_add(1, std::memory_order_relaxed);
                break;
            case SubmissionCode::delayed:
                delayed_.fetch_add(1, std::memory_order_relaxed);
                break;
            case SubmissionCode::future_timestamp:
                future_timestamps_.fetch_add(1, std::memory_order_relaxed);
                break;
            default:
                break;
        }
    }

    std::shared_ptr<IEventProcessor> processor_;
    EngineConfig config_;
    Clock clock_;
    detail::AdmissionControl admission_;
    detail::BoundedQueue<Event> queue_;
    std::vector<std::thread> workers_;

    std::atomic<EngineState> state_{EngineState::running};
    std::mutex submission_mutex_;
    std::mutex shutdown_mutex_;
    std::atomic<std::uint64_t> pending_{0};
    std::mutex idle_mutex_;
    std::condition_variable idle_cv_;

    std::vector<std::unique_ptr<WorkerAggregate>> worker_aggregates_;

    std::atomic<std::uint64_t> submitted_{0};
    std::atomic<std::uint64_t> accepted_{0};
    std::atomic<std::uint64_t> malformed_{0};
    std::atomic<std::uint64_t> invalid_payload_{0};
    std::atomic<std::uint64_t> duplicates_{0};
    std::atomic<std::uint64_t> delayed_{0};
    std::atomic<std::uint64_t> future_timestamps_{0};
    std::atomic<std::uint64_t> queue_full_{0};
    std::atomic<std::uint64_t> stopped_{0};
    std::atomic<std::uint64_t> processed_{0};
    std::atomic<std::uint64_t> processing_failed_{0};
    std::atomic<std::uint64_t> total_latency_ns_{0};
    std::atomic<std::uint64_t> max_latency_ns_{0};
};

std::string_view to_string(SubmissionCode code) noexcept {
    switch (code) {
        case SubmissionCode::accepted:
            return "accepted";
        case SubmissionCode::malformed:
            return "malformed";
        case SubmissionCode::invalid_payload:
            return "invalid_payload";
        case SubmissionCode::duplicate:
            return "duplicate";
        case SubmissionCode::delayed:
            return "delayed";
        case SubmissionCode::future_timestamp:
            return "future_timestamp";
        case SubmissionCode::queue_full:
            return "queue_full";
        case SubmissionCode::stopped:
            return "stopped";
    }
    return "unknown";
}

EventEngine::EventEngine(std::shared_ptr<IEventProcessor> processor, EngineConfig config, Clock clock)
    : impl_(std::make_unique<Impl>(std::move(processor), config, std::move(clock))) {}

EventEngine::~EventEngine() = default;

SubmissionResult EventEngine::submit_json(std::string_view json) {
    return impl_->submit_json(json);
}

void EventEngine::wait_until_idle() {
    impl_->wait_until_idle();
}

void EventEngine::shutdown() {
    impl_->shutdown();
}

AggregationSnapshot EventEngine::aggregation() const {
    return impl_->aggregation();
}

MetricsSnapshot EventEngine::metrics() const {
    return impl_->metrics();
}

}  // namespace event_engine
