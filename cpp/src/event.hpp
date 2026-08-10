#pragma once
#include <cstdint>
#include <string>
#include <optional>
#include <nlohmann/json.hpp>

namespace sfp {

enum class EventType : uint8_t { Impression, Click, Watch, Like, Unknown };

inline EventType parse_event_type(const std::string& s) {
    if (s == "impression") return EventType::Impression;
    if (s == "click") return EventType::Click;
    if (s == "watch") return EventType::Watch;
    if (s == "like") return EventType::Like;
    return EventType::Unknown;
}

struct Event {
    std::string event_id;
    int64_t ts_ms = 0;        // event time (producer clock)
    std::string user_id;
    std::string video_id;
    EventType type = EventType::Unknown;
    int64_t watch_ms = 0;     // only for watch events
};

// Parse a single JSON line into an Event. Returns nullopt on malformed input
// (malformed events are counted and skipped upstream, never fatal).
inline std::optional<Event> parse_event(const std::string& line) {
    nlohmann::json j = nlohmann::json::parse(line, nullptr, /*allow_exceptions=*/false);
    if (j.is_discarded() || !j.is_object()) return std::nullopt;
    Event e;
    try {
        e.event_id = j.at("event_id").get<std::string>();
        e.ts_ms    = j.at("ts_ms").get<int64_t>();
        e.user_id  = j.at("user_id").get<std::string>();
        e.video_id = j.at("video_id").get<std::string>();
        e.type     = parse_event_type(j.at("event_type").get<std::string>());
        if (j.contains("watch_ms")) e.watch_ms = j["watch_ms"].get<int64_t>();
    } catch (...) { return std::nullopt; }
    if (e.type == EventType::Unknown) return std::nullopt;
    return e;
}

} // namespace sfp
