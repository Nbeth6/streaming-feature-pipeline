// Minimal dependency-free test harness for the core streaming logic.
#include <cassert>
#include <iostream>
#include <vector>
#include "../src/aggregator.hpp"
#include "../src/dedup.hpp"
#include "../src/event.hpp"

using namespace sfp;
static int failures = 0;
#define CHECK(cond) do { if (!(cond)) { ++failures; \
    std::cerr << "FAIL " << __FILE__ << ":" << __LINE__ << "  " #cond "\n"; } } while (0)

static Event ev(const std::string& id, int64_t ts, const std::string& u,
                const std::string& v, EventType t, int64_t w = 0) {
    return Event{id, ts, u, v, t, w};
}

static void test_parse() {
    auto e = parse_event(R"({"event_id":"e1","ts_ms":123,"user_id":"u1","video_id":"v1","event_type":"click"})");
    CHECK(e.has_value());
    CHECK(e->type == EventType::Click);
    CHECK(!parse_event("not json").has_value());
    CHECK(!parse_event(R"({"event_id":"e1"})").has_value());
    CHECK(!parse_event(R"({"event_id":"e","ts_ms":1,"user_id":"u","video_id":"v","event_type":"weird"})").has_value());
}

static void test_dedup() {
    LruDeduper d(3);
    CHECK(d.insert("a")); CHECK(d.insert("b")); CHECK(d.insert("c"));
    CHECK(!d.insert("a"));            // duplicate
    CHECK(d.insert("d"));             // evicts LRU ("b": "a" was refreshed)
    CHECK(!d.insert("a"));
    CHECK(d.insert("b"));             // was evicted -> counts as new again
    CHECK(d.size() == 3);
}

static void test_window_aggregation() {
    std::vector<nlohmann::json> rows;
    WindowedAggregator agg(1000, 0, [&](const nlohmann::json& r) { rows.push_back(r); });
    agg.on_event(ev("1", 100, "u1", "v1", EventType::Impression));
    agg.on_event(ev("2", 200, "u1", "v1", EventType::Click));
    agg.on_event(ev("3", 300, "u2", "v1", EventType::Watch, 4000));
    agg.on_event(ev("4", 400, "u2", "v2", EventType::Impression));
    CHECK(rows.empty());              // watermark has not passed window end
    agg.on_event(ev("5", 1500, "u3", "v1", EventType::Impression)); // closes [0,1000)
    CHECK(rows.size() == 2);
    for (const auto& r : rows) {
        if (r["video_id"] == "v1") {
            CHECK(r["impressions"] == 1); CHECK(r["clicks"] == 1);
            CHECK(r["watch_ms_sum"] == 4000); CHECK(r["distinct_users"] == 2);
            CHECK(r["ctr"].get<double>() == 1.0);
        } else {
            CHECK(r["video_id"] == "v2"); CHECK(r["impressions"] == 1);
        }
    }
    agg.flush_all();
    CHECK(rows.size() == 3);          // [1000,2000) with v1 flushed at EOS
}

static void test_late_events_dropped() {
    std::vector<nlohmann::json> rows;
    WindowedAggregator agg(1000, 500, [&](const nlohmann::json& r) { rows.push_back(r); });
    agg.on_event(ev("1", 100, "u1", "v1", EventType::Impression));
    agg.on_event(ev("2", 2000, "u1", "v1", EventType::Impression)); // watermark=1500, closes [0,1000)
    CHECK(rows.size() == 1);
    agg.on_event(ev("3", 150, "u9", "v1", EventType::Click));       // too late
    CHECK(agg.late_dropped() == 1);
    CHECK(rows.size() == 1);          // closed window was not re-emitted
}

int main() {
    test_parse();
    test_dedup();
    test_window_aggregation();
    test_late_events_dropped();
    if (failures == 0) { std::cout << "all tests passed\n"; return 0; }
    std::cerr << failures << " test(s) failed\n";
    return 1;
}
