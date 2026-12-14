#pragma once

#include "sparsepp.h"
#include "json.hpp"
#include "logger.h"
#include "tsconfig.h"
#include <mutex>
#include <string>
#include <shared_mutex>
#include <mutex>
#include <fstream>
#include "tdigest.h"
#include <array>
#include <atomic>

struct latency_histogram_t {
    static constexpr std::array<uint64_t, 14> bounds_ms = {
        1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000
    };
    std::array<std::atomic<uint64_t>, bounds_ms.size() + 1> buckets{};
    std::atomic<uint64_t> sum_us{0};

    void observe(uint64_t us) {
        size_t bucket = 0;
        while(bucket < bounds_ms.size() && us > bounds_ms[bucket] * 1000) ++bucket;
        buckets[bucket].fetch_add(1, std::memory_order_relaxed);
        sum_us.fetch_add(us, std::memory_order_relaxed);
    }

    void add_to(nlohmann::json& result, const std::string& name) const {
        uint64_t cumulative = 0;
        for(size_t bucket = 0; bucket < buckets.size(); ++bucket) {
            cumulative += buckets[bucket].load(std::memory_order_relaxed);
            const auto bound = bucket < bounds_ms.size() ? std::to_string(bounds_ms[bucket]) : "+Inf";
            result[name + "_bucket{le=\"" + bound + "\"}"] = cumulative;
        }
        result[name + "_count"] = cumulative;
        result[name + "_sum"] = double(sum_us.load(std::memory_order_relaxed)) / 1000;
    }
};

class AppMetrics {
private:
    mutable std::shared_mutex mutex;

    // stores last complete window
    spp::sparse_hash_map<std::string, uint64_t>* counts;
    spp::sparse_hash_map<std::string, TDigest>* durations;

    // stores the current window
    spp::sparse_hash_map<std::string, uint64_t>* current_counts;
    spp::sparse_hash_map<std::string, TDigest>* current_durations;

    std::string access_log_path;
    std::ofstream access_log;

    AppMetrics() {
        current_counts = new spp::sparse_hash_map<std::string, uint64_t>();
        counts = new spp::sparse_hash_map<std::string, uint64_t>();

        current_durations = new spp::sparse_hash_map<std::string, TDigest>();
        durations = new spp::sparse_hash_map<std::string, TDigest>();

        access_log_path = Config::get_instance().get_access_log_path();
        if(Config::get_instance().get_enable_access_logging() && !access_log_path.empty()) {
            access_log.open(access_log_path, std::ofstream::out | std::ofstream::app);
        }
    }

    ~AppMetrics() {
        delete current_counts;
        delete counts;

        delete current_durations;
        delete durations;
    }

public:
    latency_histogram_t import_batch_total;
    latency_histogram_t import_batch_lock_wait;
    latency_histogram_t import_batch_queue_wait;

    static inline const std::string SEARCH_LABEL = "search";
    static inline const std::string DOC_WRITE_LABEL = "write";
    static inline const std::string IMPORT_LABEL = "import";
    static inline const std::string DOC_DELETE_LABEL = "delete";
    static inline const std::string OVERLOADED_LABEL = "overloaded";
    static inline const std::string CACHE_HIT_LABEL = "cache_hit";
    static inline const std::string CACHE_MISS_LABEL = "cache_miss";

    static const uint64_t METRICS_REFRESH_INTERVAL_MS = 10 * 1000;

    static AppMetrics & get_instance() {
        static AppMetrics instance;
        return instance;
    }

    AppMetrics(AppMetrics const&) = delete;
    void operator=(AppMetrics const&) = delete;

    void increment_count(const std::string& identifier, uint64_t count) {
        std::unique_lock lock(mutex);
        (*current_counts)[identifier] += count;
    }

    void increment_duration(const std::string& identifier, uint64_t duration) {
        std::unique_lock lock(mutex);
        (*current_durations)[identifier].add(duration);
    }

    void increment_write_metrics(uint64_t route_hash, uint64_t duration);

    void write_access_log(const uint64_t epoch_millis, const char* remote_ip, const std::string& path);

    void flush_access_log();

    void window_reset();

    void get(const std::string& rps_key, const std::string& latency_key, nlohmann::json &result) const;
};
