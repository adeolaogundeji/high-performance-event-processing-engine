#include <chrono>
#include <string>

#include <gtest/gtest.h>

#include "event_engine/event_parser.hpp"

namespace event_engine {
namespace {

TEST(EventParserTest, ParsesAValidEvent) {
    const auto result = EventParser::parse(
        R"({"id":"evt-1","type":"payment","timestamp_ms":123456,"payload":{"value":12.5}})");

    ASSERT_TRUE(result.ok()) << result.error;
    EXPECT_EQ(result.event->id, "evt-1");
    EXPECT_EQ(result.event->type, "payment");
    EXPECT_EQ(result.event->timestamp.time_since_epoch(), std::chrono::milliseconds{123456});
    EXPECT_DOUBLE_EQ(result.event->payload["value"].get<double>(), 12.5);
}

TEST(EventParserTest, RejectsInvalidJsonAndWrongRootType) {
    EXPECT_FALSE(EventParser::parse("{").ok());
    EXPECT_FALSE(EventParser::parse("[]").ok());
}

TEST(EventParserTest, RejectsMissingOrInvalidRequiredFields) {
    EXPECT_FALSE(EventParser::parse(R"({"type":"x","timestamp_ms":1,"payload":{}})").ok());
    EXPECT_FALSE(EventParser::parse(R"({"id":"x","timestamp_ms":1,"payload":{}})").ok());
    EXPECT_FALSE(EventParser::parse(R"({"id":"x","type":"x","payload":{}})").ok());
    EXPECT_FALSE(EventParser::parse(R"({"id":"x","type":"x","timestamp_ms":1,"payload":[]})").ok());
    EXPECT_FALSE(EventParser::parse(R"({"id":" ","type":"x","timestamp_ms":1,"payload":{}})").ok());
    EXPECT_FALSE(EventParser::parse(R"({"id":"x","type":"x","timestamp_ms":-1,"payload":{}})").ok());
}

TEST(EventParserTest, RejectsOversizedIdentifiers) {
    const std::string id(EventParser::max_id_length + 1, 'x');
    const auto json = nlohmann::json{
        {"id", id}, {"type", "test"}, {"timestamp_ms", 1}, {"payload", nlohmann::json::object()}};
    EXPECT_FALSE(EventParser::parse(json.dump()).ok());
}

TEST(EventParserTest, RejectsTimestampsOutsideTheSystemClockRange) {
    EXPECT_FALSE(EventParser::parse(
        R"({"id":"x","type":"test","timestamp_ms":9223372036854775807,"payload":{}})")
                     .ok());
}

}  // namespace
}  // namespace event_engine
