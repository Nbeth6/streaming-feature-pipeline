// feature_consumer: consumes user-interaction events (Kafka topic or JSONL
// replay file), deduplicates, aggregates them into tumbling event-time windows
// and writes ML-ready per-video feature rows to JSONL (one shard per run).
//
//   ./feature_consumer --replay ../data/events.jsonl --out features.jsonl
//   ./feature_consumer --brokers localhost:9092 --topic events --group fc1 --out features.jsonl
//
// Processing latency (consume ts - event ts) and throughput are reported to
// stderr every --report-every events and summarized at shutdown.

#include <chrono>
#include <csignal>
#include <cstring>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>
#include <algorithm>

#include "aggregator.hpp"
#include "dedup.hpp"
#include "event.hpp"

#ifdef WITH_KAFKA
#include <librdkafka/rdkafkacpp.h>
#endif

using namespace sfp;

static volatile sig_atomic_t g_stop = 0;
static void handle_sigint(int) { g_stop = 1; }

static int64_t now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

struct Stats {
    int64_t consumed = 0, malformed = 0, duplicates = 0;
    std::vector<double> latencies_ms; // reservoir for percentiles
    void record_latency(double l) {
        if (latencies_ms.size() < 2'000'000) latencies_ms.push_back(l);
    }
    double pct(double p) {
        if (latencies_ms.empty()) return 0.0;
        std::vector<double> v = latencies_ms;
        size_t k = static_cast<size_t>(p * (v.size() - 1));
        std::nth_element(v.begin(), v.begin() + k, v.end());
        return v[k];
    }
};

int main(int argc, char** argv) {
    std::string brokers, topic, group = "feature-consumer";
    std::string replay_path, out_path = "features.jsonl";
    int64_t window_ms = 10'000, lateness_ms = 5'000, report_every = 100'000;
    bool synthetic_clock = false; // replay mode: latency vs. wall clock is meaningless

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto next = [&]() -> std::string { return (i + 1 < argc) ? argv[++i] : ""; };
        if (a == "--brokers") brokers = next();
        else if (a == "--topic") topic = next();
        else if (a == "--group") group = next();
        else if (a == "--replay") { replay_path = next(); synthetic_clock = true; }
        else if (a == "--out") out_path = next();
        else if (a == "--window-ms") window_ms = std::stoll(next());
        else if (a == "--lateness-ms") lateness_ms = std::stoll(next());
        else if (a == "--report-every") report_every = std::stoll(next());
        else { std::cerr << "unknown arg: " << a << "\n"; return 2; }
    }
    if (replay_path.empty() && (brokers.empty() || topic.empty())) {
        std::cerr << "need --replay FILE or --brokers B --topic T\n";
        return 2;
    }

    std::signal(SIGINT, handle_sigint);
    std::ofstream out(out_path);
    if (!out) { std::cerr << "cannot open " << out_path << "\n"; return 1; }

    int64_t emitted = 0;
    WindowedAggregator agg(window_ms, lateness_ms,
                           [&](const nlohmann::json& row) { out << row.dump() << "\n"; ++emitted; });
    LruDeduper dedup(5'000'000);
    Stats st;
    const int64_t t_start = now_ms();

    auto process_line = [&](const std::string& line) {
        auto ev = parse_event(line);
        if (!ev) { ++st.malformed; return; }
        if (!dedup.insert(ev->event_id)) { ++st.duplicates; return; }
        if (!synthetic_clock) st.record_latency(static_cast<double>(now_ms() - ev->ts_ms));
        agg.on_event(*ev);
        if (++st.consumed % report_every == 0) {
            double secs = (now_ms() - t_start) / 1000.0;
            std::cerr << "[progress] consumed=" << st.consumed
                      << " thr=" << static_cast<int64_t>(st.consumed / std::max(secs, 1e-9)) << " ev/s"
                      << " dup=" << st.duplicates << " bad=" << st.malformed
                      << " open_windows=" << agg.open_windows() << "\n";
        }
    };

    if (!replay_path.empty()) {
        std::ifstream in(replay_path);
        if (!in) { std::cerr << "cannot open " << replay_path << "\n"; return 1; }
        std::string line;
        while (!g_stop && std::getline(in, line)) process_line(line);
    } else {
#ifdef WITH_KAFKA
        std::string err;
        auto* conf = RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL);
        conf->set("bootstrap.servers", brokers, err);
        conf->set("group.id", group, err);
        conf->set("auto.offset.reset", "earliest", err);
        conf->set("enable.auto.commit", "true", err);
        RdKafka::KafkaConsumer* consumer = RdKafka::KafkaConsumer::create(conf, err);
        if (!consumer) { std::cerr << "consumer error: " << err << "\n"; return 1; }
        consumer->subscribe({topic});
        while (!g_stop) {
            std::unique_ptr<RdKafka::Message> msg(consumer->consume(500));
            if (msg->err() == RdKafka::ERR_NO_ERROR) {
                process_line(std::string(static_cast<const char*>(msg->payload()), msg->len()));
            } else if (msg->err() != RdKafka::ERR__TIMED_OUT &&
                       msg->err() != RdKafka::ERR__PARTITION_EOF) {
                std::cerr << "kafka error: " << msg->errstr() << "\n";
            }
        }
        consumer->close();
        delete consumer;
        delete conf;
#else
        std::cerr << "built without Kafka support (WITH_KAFKA=OFF); use --replay\n";
        return 1;
#endif
    }

    agg.flush_all();
    const double secs = (now_ms() - t_start) / 1000.0;
    std::cerr << "== summary ==\n"
              << "consumed=" << st.consumed << " duplicates=" << st.duplicates
              << " malformed=" << st.malformed << " late_dropped=" << agg.late_dropped()
              << " feature_rows=" << emitted << "\n"
              << "wall_s=" << secs
              << " throughput_ev_s=" << static_cast<int64_t>(st.consumed / std::max(secs, 1e-9)) << "\n";
    if (!synthetic_clock)
        std::cerr << "e2e_latency_ms p50=" << st.pct(0.50) << " p95=" << st.pct(0.95)
                  << " p99=" << st.pct(0.99) << "\n";
    return 0;
}
