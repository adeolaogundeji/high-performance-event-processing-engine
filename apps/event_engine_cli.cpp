#include <charconv>
#include <chrono>
#include <cstddef>
#include <exception>
#include <fstream>
#include <iostream>
#include <memory>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>

#include <nlohmann/json.hpp>

#include "event_engine/event_engine.hpp"
#include "event_engine/processor.hpp"

namespace {

struct Options {
    event_engine::EngineConfig config;
    std::string input_path;
    bool help{false};
};

[[nodiscard]] std::size_t parse_size(std::string_view value, std::string_view option) {
    std::size_t parsed = 0;
    const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), parsed);
    if (error != std::errc{} || end != value.data() + value.size()) {
        throw std::invalid_argument(std::string{option} + " requires a non-negative integer");
    }
    return parsed;
}

[[nodiscard]] std::chrono::milliseconds parse_milliseconds(
    std::string_view value,
    std::string_view option) {
    const auto parsed = parse_size(value, option);
    using Rep = std::chrono::milliseconds::rep;
    if (parsed > static_cast<std::size_t>(std::numeric_limits<Rep>::max())) {
        throw std::invalid_argument(std::string{option} + " is outside the supported duration range");
    }
    return std::chrono::milliseconds{static_cast<Rep>(parsed)};
}

[[nodiscard]] Options parse_options(int argc, char** argv) {
    Options options;
    for (int index = 1; index < argc; ++index) {
        const std::string_view argument{argv[index]};
        if (argument == "--help" || argument == "-h") {
            options.help = true;
            continue;
        }
        if (index + 1 >= argc) {
            throw std::invalid_argument(std::string{argument} + " requires a value");
        }

        const std::string_view value{argv[++index]};
        if (argument == "--workers") {
            options.config.worker_count = parse_size(value, argument);
        } else if (argument == "--queue-capacity") {
            options.config.queue_capacity = parse_size(value, argument);
        } else if (argument == "--max-event-bytes") {
            options.config.max_event_size_bytes = parse_size(value, argument);
        } else if (argument == "--max-age-ms") {
            options.config.max_event_age = parse_milliseconds(value, argument);
        } else if (argument == "--future-tolerance-ms") {
            options.config.future_tolerance = parse_milliseconds(value, argument);
        } else if (argument == "--dedup-retention-ms") {
            options.config.dedup_retention = parse_milliseconds(value, argument);
        } else if (argument == "--input") {
            options.input_path = value;
        } else {
            throw std::invalid_argument("unknown option: " + std::string{argument});
        }
    }
    return options;
}

void print_help(std::ostream& output) {
    output << "High Performance Event Processing Engine\n\n"
              "Reads one JSON event per line from stdin or --input.\n\n"
              "Options:\n"
              "  --workers N                 Worker threads (0 = hardware concurrency)\n"
              "  --queue-capacity N          Maximum queued events\n"
              "  --max-event-bytes N         Maximum JSON size per event\n"
              "  --max-age-ms N              Reject events older than N milliseconds\n"
              "  --future-tolerance-ms N     Allowed clock skew into the future\n"
              "  --dedup-retention-ms N      How long accepted IDs remain duplicates\n"
              "  --input PATH                Read NDJSON from a file instead of stdin\n"
              "  --help                      Show this message\n";
}

[[nodiscard]] nlohmann::json output_json(
    const event_engine::AggregationSnapshot& aggregation,
    const event_engine::MetricsSnapshot& metrics) {
    nlohmann::json by_type = nlohmann::json::object();
    for (const auto& [type, aggregate] : aggregation.by_type) {
        by_type[type] = {{"count", aggregate.count}, {"sum", aggregate.sum}};
    }

    return {
        {"result", {{"count", aggregation.count}, {"sum", aggregation.sum}, {"by_type", by_type}}},
        {"metrics",
         {
             {"submitted", metrics.submitted},
             {"accepted", metrics.accepted},
             {"malformed", metrics.malformed},
             {"invalid_payload", metrics.invalid_payload},
             {"duplicates", metrics.duplicates},
             {"delayed", metrics.delayed},
             {"future_timestamps", metrics.future_timestamps},
             {"queue_full", metrics.queue_full},
             {"stopped", metrics.stopped},
             {"processed", metrics.processed},
             {"processing_failed", metrics.processing_failed},
             {"average_processing_latency_ms", metrics.average_processing_latency_ms},
             {"max_processing_latency_ms", metrics.max_processing_latency_ms},
         }},
    };
}

}  // namespace

int main(int argc, char** argv) {
    try {
        const auto options = parse_options(argc, argv);
        if (options.help) {
            print_help(std::cout);
            return 0;
        }

        std::ifstream input_file;
        std::istream* input = &std::cin;
        if (!options.input_path.empty()) {
            input_file.open(options.input_path);
            if (!input_file) {
                throw std::runtime_error("unable to open input file: " + options.input_path);
            }
            input = &input_file;
        }

        auto processor = std::make_shared<event_engine::SumProcessor>();
        event_engine::EventEngine engine{processor, options.config};

        std::string line;
        std::size_t line_number = 0;
        while (std::getline(*input, line)) {
            ++line_number;
            if (line.find_first_not_of(" \t\r\n") == std::string::npos) {
                continue;
            }
            const auto result = engine.submit_json(line);
            if (!result.accepted()) {
                std::cerr << nlohmann::json{
                                 {"line", line_number},
                                 {"status", event_engine::to_string(result.code)},
                                 {"message", result.message},
                             }
                                 .dump()
                          << '\n';
            }
        }

        engine.shutdown();
        std::cout << output_json(engine.aggregation(), engine.metrics()).dump(2) << '\n';
        return 0;
    } catch (const std::exception& exception) {
        std::cerr << "error: " << exception.what() << '\n';
        return 1;
    }
}
