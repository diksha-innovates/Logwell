// Logwell broker: accepts PRODUCE and CONSUME connections over TCP,
// appends records to segmented per-topic log files on disk, and streams
// records back to consumers starting at any logical byte offset they
// request (enabling independent, resumable consumer offsets).
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#include <csignal>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include "protocol.h"
#include "topic_log.h"

using namespace logwell;

static std::atomic<bool> g_running{true};
static std::string g_data_dir = "data";
static uint64_t g_max_segment_bytes = 10ull * 1024 * 1024; // 10MB default

struct TopicStats {
    std::atomic<uint64_t> messages{0};
    std::atomic<uint64_t> bytes{0};
};

class Broker {
public:
    Broker(std::string data_dir, uint64_t max_seg_bytes)
        : data_dir_(std::move(data_dir)), max_seg_bytes_(max_seg_bytes) {}

    TopicLog& topic_log(const std::string& topic) {
        std::lock_guard<std::mutex> lk(mu_);
        auto it = logs_.find(topic);
        if (it == logs_.end()) {
            auto log = std::make_unique<TopicLog>(data_dir_, topic, max_seg_bytes_);
            auto* ptr = log.get();
            logs_.emplace(topic, std::move(log));
            stats_.emplace(topic, std::make_unique<TopicStats>());
            return *ptr;
        }
        return *it->second;
    }

    TopicStats& stats_for(const std::string& topic) {
        std::lock_guard<std::mutex> lk(mu_);
        auto it = stats_.find(topic);
        if (it == stats_.end()) {
            stats_.emplace(topic, std::make_unique<TopicStats>());
            return *stats_[topic];
        }
        return *it->second;
    }

    void report_loop() {
        std::map<std::string, uint64_t> last_msgs, last_bytes;
        auto last_time = std::chrono::steady_clock::now();
        while (g_running.load()) {
            std::this_thread::sleep_for(std::chrono::seconds(2));
            auto now = std::chrono::steady_clock::now();
            double secs = std::chrono::duration<double>(now - last_time).count();
            last_time = now;
            std::lock_guard<std::mutex> lk(mu_);
            if (stats_.empty()) continue;
            for (auto& [topic, st] : stats_) {
                uint64_t msgs = st->messages.load();
                uint64_t bytes = st->bytes.load();
                uint64_t dm = msgs - last_msgs[topic];
                uint64_t db = bytes - last_bytes[topic];
                last_msgs[topic] = msgs;
                last_bytes[topic] = bytes;
                double mps = secs > 0 ? dm / secs : 0;
                double bps = secs > 0 ? db / secs : 0;
                if (dm > 0 || msgs > 0) {
                    printf("[stats] topic=%-12s total_msgs=%-8llu total_bytes=%-10llu  rate=%.1f msg/s %.1f KB/s\n",
                           topic.c_str(),
                           static_cast<unsigned long long>(msgs),
                           static_cast<unsigned long long>(bytes),
                           mps, bps / 1024.0);
                    fflush(stdout);
                }
            }
        }
    }

private:
    std::string data_dir_;
    uint64_t max_seg_bytes_;
    std::mutex mu_;
    std::map<std::string, std::unique_ptr<TopicLog>> logs_;
    std::map<std::string, std::unique_ptr<TopicStats>> stats_;
};

static Broker* g_broker = nullptr;

static void handle_produce(int fd, const std::string& topic) {
    TopicLog& log = g_broker->topic_log(topic);
    TopicStats& stats = g_broker->stats_for(topic);
    std::vector<uint8_t> payload;
    while (g_running.load()) {
        uint8_t hdr[4];
        if (!recv_all(fd, hdr, 4)) break;
        uint32_t len = read_u32(hdr);
        if (len > MAX_RECORD_SIZE) break;
        payload.resize(len);
        if (len > 0 && !recv_all(fd, payload.data(), len)) break;
        log.append(payload.data(), len);
        stats.messages.fetch_add(1);
        stats.bytes.fetch_add(len);
    }
}

// Finds the segment containing `offset` and returns (path, local_start_of_segment).
// If offset falls beyond all sealed segments, returns the active (last) segment.
static bool locate_segment(const std::string& dir, uint64_t offset,
                            std::string& path, uint64_t& seg_start) {
    auto segs = list_segments(dir);
    if (segs.empty()) return false;
    // pick the last segment whose start <= offset (falls back to the first)
    seg_start = segs[0];
    for (auto s : segs) {
        if (s <= offset) seg_start = s;
    }
    path = segment_path(dir, seg_start);
    return true;
}

static void handle_consume(int fd, const std::string& topic, uint64_t start_offset) {
    TopicLog& log = g_broker->topic_log(topic); // ensures dir exists
    std::string dir = log.dir();
    uint64_t offset = start_offset;

    while (g_running.load()) {
        std::string path;
        uint64_t seg_start;
        if (!locate_segment(dir, offset, path, seg_start)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            continue;
        }
        FILE* fp = fopen(path.c_str(), "rb");
        if (!fp) { std::this_thread::sleep_for(std::chrono::milliseconds(100)); continue; }
        uint64_t local_pos = offset - seg_start;
        fseek(fp, static_cast<long>(local_pos), SEEK_SET);

        bool need_new_segment = false;
        while (g_running.load() && !need_new_segment) {
            uint8_t hdr[4];
            size_t got = fread(hdr, 1, 4, fp);
            if (got < 4) {
                // Not enough data yet in this segment. Check if a newer
                // segment exists already (this one is sealed) -> move on.
                auto segs = list_segments(dir);
                bool newer_exists = !segs.empty() && segs.back() > seg_start;
                if (newer_exists) { need_new_segment = true; break; }
                std::this_thread::sleep_for(std::chrono::milliseconds(80));
                clearerr(fp);
                fseek(fp, static_cast<long>(local_pos), SEEK_SET);
                continue;
            }
            uint32_t len = read_u32(hdr);
            std::vector<uint8_t> payload(len);
            if (len > 0) {
                size_t pgot = fread(payload.data(), 1, len, fp);
                if (pgot < len) {
                    // partial record written so far; wait and retry from same pos
                    std::this_thread::sleep_for(std::chrono::milliseconds(80));
                    fseek(fp, static_cast<long>(local_pos), SEEK_SET);
                    continue;
                }
            }
            // send: [8-byte offset][4-byte len][payload]
            uint8_t out_hdr[12];
            write_u64(out_hdr, offset);
            write_u32(out_hdr + 8, len);
            if (!send_all(fd, out_hdr, 12) || (len > 0 && !send_all(fd, payload.data(), len))) {
                fclose(fp);
                return; // client disconnected
            }
            local_pos += 4 + len;
            offset += 4 + len;
        }
        fclose(fp);
    }
}

static void client_thread(int fd) {
    std::string line;
    if (!recv_line(fd, line)) { close(fd); return; }
    // Expected: "PRODUCE <topic>" or "CONSUME <topic> <offset>"
    char cmd[16] = {0};
    char topic[256] = {0};
    unsigned long long offset = 0;
    int n = sscanf(line.c_str(), "%15s %255s %llu", cmd, topic, &offset);
    if (n < 2) { close(fd); return; }
    std::string command(cmd);
    std::string topic_str(topic);
    if (command == "PRODUCE") {
        handle_produce(fd, topic_str);
    } else if (command == "CONSUME") {
        handle_consume(fd, topic_str, static_cast<uint64_t>(offset));
    }
    close(fd);
}

int main(int argc, char** argv) {
    int port = 9092;
    for (int i = 1; i < argc; i++) {
        std::string arg = argv[i];
        if (arg == "--port" && i + 1 < argc) port = std::atoi(argv[++i]);
        else if (arg == "--data-dir" && i + 1 < argc) g_data_dir = argv[++i];
        else if (arg == "--segment-bytes" && i + 1 < argc) g_max_segment_bytes = std::strtoull(argv[++i], nullptr, 10);
    }

    signal(SIGPIPE, SIG_IGN);

    Broker broker(g_data_dir, g_max_segment_bytes);
    g_broker = &broker;

    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    int opt = 1;
    setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);
    if (bind(listen_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        perror("bind");
        return 1;
    }
    if (listen(listen_fd, 64) < 0) {
        perror("listen");
        return 1;
    }

    printf("Logwell broker listening on port %d, data-dir=%s, segment-bytes=%llu\n",
           port, g_data_dir.c_str(), static_cast<unsigned long long>(g_max_segment_bytes));
    fflush(stdout);

    std::thread stats_thread([&broker]() { broker.report_loop(); });

    std::vector<std::thread> workers;
    while (g_running.load()) {
        sockaddr_in client_addr{};
        socklen_t len = sizeof(client_addr);
        int client_fd = accept(listen_fd, reinterpret_cast<sockaddr*>(&client_addr), &len);
        if (client_fd < 0) {
            if (!g_running.load()) break;
            continue;
        }
        workers.emplace_back(client_thread, client_fd);
    }
    for (auto& t : workers) if (t.joinable()) t.join();
    stats_thread.join();
    close(listen_fd);
    return 0;
}
