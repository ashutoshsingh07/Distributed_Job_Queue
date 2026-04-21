/**
 * C++17 Worker Process — Distributed Job Queue System
 *
 * INTERVIEW NOTES:
 *   This worker uses a tight poll loop against Redis using BZPOPMIN
 *   (blocking sorted-set pop). This is more efficient than busy-waiting
 *   because the thread sleeps in the kernel until Redis has a job.
 *
 *   Concurrency model: multiple worker processes (not threads) for isolation.
 *   Each process is independent — a crash in one doesn't affect others.
 *   Orchestrated via Docker Compose with `replicas: N`.
 *
 *   Retry logic: exponential backoff — delays grow as 1s, 2s, 4s, 8s...
 *   This prevents thundering-herd when a downstream dependency recovers.
 *
 *   Dead letter queue (DLQ): jobs that exceed max_retries are moved here.
 *   The DLQ is a Redis sorted set keyed by failure timestamp.
 *   An admin can inspect it, fix the underlying issue, then re-enqueue.
 */

#include <iostream>
#include <string>
#include <thread>
#include <chrono>
#include <cmath>
#include <optional>
#include <stdexcept>

// nlohmann/json for JSON parsing (header-only)
#include "json.hpp"
// hiredis for Redis connectivity
#include <hiredis/hiredis.h>

using json = nlohmann::json;
using namespace std::chrono_literals;

// ─── Configuration ────────────────────────────────────────────────────────────
struct Config {
    std::string redis_host      = "redis";
    int         redis_port      = 6379;
    std::string queue_key       = "jobs:pending";
    std::string dlq_key         = "jobs:dead_letter";
    std::string worker_id       = "cpp-worker-1";
    int         poll_timeout_s  = 5;    // BZPOPMIN block timeout
    double      base_retry_delay = 1.0; // seconds
    double      retry_multiplier = 2.0;
    int         max_retries     = 3;

    static Config from_env() {
        Config cfg;
        if (auto v = std::getenv("REDIS_HOST"))      cfg.redis_host = v;
        if (auto v = std::getenv("REDIS_PORT"))      cfg.redis_port = std::stoi(v);
        if (auto v = std::getenv("QUEUE_KEY"))       cfg.queue_key = v;
        if (auto v = std::getenv("DLQ_KEY"))         cfg.dlq_key = v;
        if (auto v = std::getenv("WORKER_ID"))       cfg.worker_id = v;
        return cfg;
    }
};

// ─── Redis client wrapper ─────────────────────────────────────────────────────
class RedisClient {
public:
    explicit RedisClient(const std::string& host, int port) {
        ctx_ = redisConnect(host.c_str(), port);
        if (!ctx_ || ctx_->err) {
            std::string err = ctx_ ? ctx_->errstr : "allocation failure";
            throw std::runtime_error("Redis connection failed: " + err);
        }
        std::cout << "[Redis] Connected to " << host << ":" << port << "\n";
    }

    ~RedisClient() {
        if (ctx_) redisFree(ctx_);
    }

    // BZPOPMIN: block until an element is available or timeout expires.
    // Returns the job JSON string, or nullopt on timeout.
    //
    // INTERVIEW: Why sorted set (ZADD/BZPOPMIN) instead of LIST (RPUSH/BLPOP)?
    //   - Sorted set score encodes priority: score = -priority
    //   - BZPOPMIN always returns the lowest score = highest priority job
    //   - LIST is FIFO only — no priority ordering
    std::optional<std::pair<std::string, double>> blocking_pop(
        const std::string& key, int timeout_s)
    {
        auto* reply = static_cast<redisReply*>(
            redisCommand(ctx_, "BZPOPMIN %s %d", key.c_str(), timeout_s)
        );

        if (!reply || reply->type == REDIS_REPLY_NIL || reply->type == REDIS_REPLY_ERROR) {
            if (reply) freeReplyObject(reply);
            return std::nullopt;
        }

        // BZPOPMIN returns: [key, member, score]
        if (reply->type == REDIS_REPLY_ARRAY && reply->elements == 3) {
            std::string member = reply->element[1]->str;
            double score = std::stod(reply->element[2]->str);
            freeReplyObject(reply);
            return std::make_pair(member, score);
        }

        freeReplyObject(reply);
        return std::nullopt;
    }

    void zadd(const std::string& key, double score, const std::string& member) {
        auto* reply = static_cast<redisReply*>(
            redisCommand(ctx_, "ZADD %s %f %s", key.c_str(), score, member.c_str())
        );
        if (reply) freeReplyObject(reply);
    }

    // Publish a status update (pub/sub for real-time notifications)
    void publish(const std::string& channel, const std::string& message) {
        auto* reply = static_cast<redisReply*>(
            redisCommand(ctx_, "PUBLISH %s %s", channel.c_str(), message.c_str())
        );
        if (reply) freeReplyObject(reply);
    }

private:
    redisContext* ctx_ = nullptr;
};

// ─── HTTP client for Postgres updates ────────────────────────────────────────
// In production: use libcurl or a proper HTTP library.
// For simplicity here: we call the Python gateway's internal API.
// INTERVIEW: An alternative is for the worker to write directly to Postgres
// using libpqxx. That removes the gateway as a dependency but couples the
// worker to the DB schema.
void update_job_status(
    const std::string& job_id,
    const std::string& status,
    const std::string& result_json,
    const std::string& error_msg,
    const std::string& worker_id)
{
    // In a real implementation: libcurl POST to gateway /internal/jobs/{id}/update
    // For this demo: log the update
    std::cout << "[DB Update] job=" << job_id
              << " status=" << status
              << " worker=" << worker_id
              << "\n";
}

// ─── Job processor ────────────────────────────────────────────────────────────
/**
 * Process a single job.
 *
 * INTERVIEW: In a real system, job_type dispatches to different handlers.
 * This is the Strategy pattern: each job_type has a corresponding processor.
 * New job types can be added without changing the worker loop.
 */
json process_job(const std::string& job_type, const json& payload) {
    std::cout << "[Worker] Processing job_type=" << job_type << "\n";

    if (job_type == "cpp_analysis") {
        // Simulate C++ static analysis work
        std::string file_path = payload.value("file_path", "unknown");
        std::cout << "[Worker] Analyzing: " << file_path << "\n";
        std::this_thread::sleep_for(500ms);  // Simulate work
        return {{"status", "analyzed"}, {"file", file_path}, {"issues_found", 0}};
    }

    if (job_type == "data_processing") {
        int record_count = payload.value("record_count", 0);
        std::cout << "[Worker] Processing " << record_count << " records\n";
        std::this_thread::sleep_for(200ms);
        return {{"processed", record_count}, {"duration_ms", 200}};
    }

    throw std::runtime_error("Unknown job_type: " + job_type);
}

// ─── Retry logic ─────────────────────────────────────────────────────────────
/**
 * Exponential backoff delay.
 *
 * INTERVIEW: Why exponential backoff?
 *   If a job fails because a downstream service (e.g., DB) is overloaded,
 *   retrying immediately makes the problem worse (more load).
 *   Exponential backoff gives the system time to recover.
 *   Jitter (randomness) prevents multiple workers from retrying in sync.
 */
void sleep_with_backoff(int retry_count, double base_delay, double multiplier) {
    double delay = base_delay * std::pow(multiplier, retry_count);
    double jitter = (rand() % 1000) / 1000.0;  // 0-1 second jitter
    double total = delay + jitter;
    std::cout << "[Worker] Backing off " << total << "s before retry\n";
    std::this_thread::sleep_for(
        std::chrono::milliseconds(static_cast<int>(total * 1000))
    );
}

// ─── Main worker loop ─────────────────────────────────────────────────────────
int main() {
    Config cfg = Config::from_env();

    std::cout << "╔══════════════════════════════════════╗\n"
              << "║   C++17 Job Queue Worker             ║\n"
              << "║   ID: " << cfg.worker_id << "\n"
              << "╚══════════════════════════════════════╝\n";

    RedisClient redis(cfg.redis_host, cfg.redis_port);

    // Main event loop
    while (true) {
        // Block until a job is available (or timeout)
        auto result = redis.blocking_pop(cfg.queue_key, cfg.poll_timeout_s);

        if (!result) {
            // Timeout — no jobs available, loop back and wait
            continue;
        }

        auto [payload_str, score] = *result;

        json queue_entry;
        try {
            queue_entry = json::parse(payload_str);
        } catch (const json::exception& e) {
            std::cerr << "[ERROR] Invalid JSON in queue: " << e.what() << "\n";
            continue;
        }

        std::string job_id   = queue_entry.value("job_id", "unknown");
        std::string job_type = queue_entry.value("job_type", "unknown");
        int retry_count      = queue_entry.value("retry_count", 0);
        json job_payload     = queue_entry.value("payload", json::object());

        std::cout << "[Worker] Dequeued job_id=" << job_id
                  << " type=" << job_type
                  << " retry=" << retry_count << "\n";

        // Mark as running
        update_job_status(job_id, "running", "{}", "", cfg.worker_id);
        redis.publish("job_updates", json{{"job_id", job_id}, {"status", "running"}}.dump());

        try {
            json job_result = process_job(job_type, job_payload);

            // Success
            update_job_status(job_id, "completed", job_result.dump(), "", cfg.worker_id);
            redis.publish("job_updates",
                json{{"job_id", job_id}, {"status", "completed"}}.dump());
            std::cout << "[Worker] Completed job_id=" << job_id << "\n";

        } catch (const std::exception& e) {
            std::cerr << "[Worker] Job failed: " << e.what() << "\n";

            if (retry_count < cfg.max_retries) {
                // Re-enqueue with incremented retry count
                queue_entry["retry_count"] = retry_count + 1;
                sleep_with_backoff(retry_count, cfg.base_retry_delay, cfg.retry_multiplier);

                redis.zadd(cfg.queue_key, score, queue_entry.dump());
                update_job_status(job_id, "pending", "{}", e.what(), cfg.worker_id);
                std::cout << "[Worker] Re-enqueued job_id=" << job_id
                          << " (retry " << retry_count + 1 << "/" << cfg.max_retries << ")\n";
            } else {
                // Max retries exceeded → Dead Letter Queue
                double dlq_score = static_cast<double>(
                    std::chrono::system_clock::now().time_since_epoch().count()
                );
                json dlq_entry = queue_entry;
                dlq_entry["final_error"] = e.what();
                dlq_entry["failed_at"] = dlq_score;

                redis.zadd(cfg.dlq_key, dlq_score, dlq_entry.dump());
                update_job_status(job_id, "failed", "{}", e.what(), cfg.worker_id);
                redis.publish("job_updates",
                    json{{"job_id", job_id}, {"status", "failed"}, {"error", e.what()}}.dump());

                std::cerr << "[Worker] Job " << job_id << " moved to DLQ after "
                          << cfg.max_retries << " retries\n";
            }
        }
    }

    return 0;
}
