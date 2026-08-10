#pragma once
#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <nlohmann/json.hpp>

#include "event.hpp"

namespace sfp {

// Per-(video, window) accumulator.
struct VideoWindowAgg {
    int64_t impressions = 0;
    int64_t clicks = 0;
    int64_t watches = 0;
    int64_t likes = 0;
    int64_t watch_ms_sum = 0;
    std::unordered_set<uint64_t> user_hashes; // distinct users (hashed ids)

    void add(const Event& e) {
        switch (e.type) {
            case EventType::Impression: ++impressions; break;
            case EventType::Click:      ++clicks; break;
            case EventType::Watch:      ++watches; watch_ms_sum += e.watch_ms; break;
            case EventType::Like:       ++likes; break;
            default: break;
        }
        user_hashes.insert(std::hash<std::string>{}(e.user_id));
    }
};

// Event-time tumbling-window aggregator with watermark-based window closing.
//
//   - Windows are [k*W, (k+1)*W) in event time (ts_ms).
//   - The watermark trails max observed event time by `allowed_lateness_ms`.
//   - A window is emitted (flushed) once the watermark passes its end; events
//     arriving later than that are counted in `late_dropped` instead of
//     corrupting already-emitted features.
//
// Emitted rows are ML-ready per-video feature snapshots (CTR, watch time,
// distinct users, ...) handed to a sink callback (file writer in main.cpp).
class WindowedAggregator {
public:
    using Sink = std::function<void(const nlohmann::json&)>;

    WindowedAggregator(int64_t window_ms, int64_t allowed_lateness_ms, Sink sink)
        : window_ms_(window_ms), lateness_ms_(allowed_lateness_ms), sink_(std::move(sink)) {}

    void on_event(const Event& e) {
        max_event_ts_ = std::max(max_event_ts_, e.ts_ms);
        const int64_t wstart = (e.ts_ms / window_ms_) * window_ms_;
        const int64_t watermark = max_event_ts_ - lateness_ms_;
        if (wstart + window_ms_ <= watermark && windows_.find(wstart) == windows_.end()) {
            ++late_dropped_;  // window already closed and flushed
            return;
        }
        windows_[wstart][e.video_id].add(e);
        flush_up_to(watermark);
    }

    // Flush every open window (end of stream / shutdown).
    void flush_all() { flush_up_to(INT64_MAX); }

    int64_t late_dropped() const { return late_dropped_; }
    size_t open_windows() const { return windows_.size(); }

private:
    void flush_up_to(int64_t watermark) {
        for (auto it = windows_.begin(); it != windows_.end();) {
            const int64_t wstart = it->first;
            if (wstart + window_ms_ > watermark) break; // map is ordered by window start
            for (const auto& [video_id, agg] : it->second) {
                nlohmann::json row = {
                    {"window_start_ms", wstart},
                    {"window_end_ms", wstart + window_ms_},
                    {"video_id", video_id},
                    {"impressions", agg.impressions},
                    {"clicks", agg.clicks},
                    {"watches", agg.watches},
                    {"likes", agg.likes},
                    {"watch_ms_sum", agg.watch_ms_sum},
                    {"distinct_users", agg.user_hashes.size()},
                    {"ctr", agg.impressions > 0
                                ? static_cast<double>(agg.clicks) / static_cast<double>(agg.impressions)
                                : 0.0},
                    {"avg_watch_ms", agg.watches > 0
                                ? static_cast<double>(agg.watch_ms_sum) / static_cast<double>(agg.watches)
                                : 0.0},
                };
                sink_(row);
            }
            it = windows_.erase(it);
        }
    }

    int64_t window_ms_;
    int64_t lateness_ms_;
    Sink sink_;
    int64_t max_event_ts_ = 0;
    int64_t late_dropped_ = 0;
    // ordered by window start so watermark flushing walks from the oldest window
    std::map<int64_t, std::unordered_map<std::string, VideoWindowAgg>> windows_;
};

} // namespace sfp
