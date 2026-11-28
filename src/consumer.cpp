// Logwell consumer: connects to the broker, requests records for a topic
// starting at its own persisted offset, and saves its offset as it reads --
// so it can disconnect and later resume exactly where it left off, even
// picking up messages produced while it was offline.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <string>
#include <sys/stat.h>
#include <vector>

#include "protocol.h"

using namespace logwell;

static std::string offset_file_path(const std::string& dir, const std::string& topic,
                                     const std::string& consumer_id) {
    return dir + "/" + topic + "_" + consumer_id + ".offset";
}

static uint64_t load_offset(const std::string& path) {
    std::ifstream f(path);
    if (!f) return 0;
    uint64_t v = 0;
    f >> v;
    return v;
}

static void save_offset(const std::string& path, uint64_t offset) {
    std::ofstream f(path, std::ios::trunc);
    f << offset;
}

static int connect_to(const std::string& host, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    inet_pton(AF_INET, host.c_str(), &addr.sin_addr);
    if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        perror("connect");
        exit(1);
    }
    return fd;
}

int main(int argc, char** argv) {
    std::string host = "127.0.0.1";
    int port = 9092;
    std::string topic = "demo";
    std::string consumer_id = "c1";
    std::string offset_dir = "consumer_offsets";
    int max_messages = -1; // -1 = run forever (until idle_timeout_ms with nothing new)
    int idle_timeout_ms = 1500; // exit after this long with no new data, if max_messages < 0

    for (int i = 1; i < argc; i++) {
        std::string a = argv[i];
        if (a == "--host" && i + 1 < argc) host = argv[++i];
        else if (a == "--port" && i + 1 < argc) port = std::atoi(argv[++i]);
        else if (a == "--topic" && i + 1 < argc) topic = argv[++i];
        else if (a == "--id" && i + 1 < argc) consumer_id = argv[++i];
        else if (a == "--offset-dir" && i + 1 < argc) offset_dir = argv[++i];
        else if (a == "--max-messages" && i + 1 < argc) max_messages = std::atoi(argv[++i]);
        else if (a == "--idle-timeout-ms" && i + 1 < argc) idle_timeout_ms = std::atoi(argv[++i]);
    }

    mkdir(offset_dir.c_str(), 0755);
    std::string off_path = offset_file_path(offset_dir, topic, consumer_id);
    uint64_t offset = load_offset(off_path);
    printf("[consumer %s] starting at persisted offset=%llu\n", consumer_id.c_str(),
           static_cast<unsigned long long>(offset));

    int fd = connect_to(host, port);
    // set a receive timeout so we can detect "no new data" and exit cleanly for the demo
    struct timeval tv{};
    tv.tv_sec = idle_timeout_ms / 1000;
    tv.tv_usec = (idle_timeout_ms % 1000) * 1000;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    std::string hdr_line = "CONSUME " + topic + " " + std::to_string(offset) + "\n";
    send_all(fd, hdr_line.data(), hdr_line.size());

    int received = 0;
    uint64_t total_bytes = 0;
    auto start = std::chrono::steady_clock::now();

    while (max_messages < 0 || received < max_messages) {
        uint8_t hdr[12];
        if (!recv_all(fd, hdr, 12)) break; // EOF, error, or idle timeout
        uint64_t rec_offset = read_u64(hdr);
        uint32_t len = read_u32(hdr + 8);
        std::vector<uint8_t> payload(len);
        if (len > 0 && !recv_all(fd, payload.data(), len)) break;

        received++;
        total_bytes += 12 + len;
        offset = rec_offset + 4 + len;
        save_offset(off_path, offset);

        if (received <= 3 || received % 200 == 0) {
            std::string preview(reinterpret_cast<char*>(payload.data()),
                                 std::min<uint32_t>(len, 40));
            printf("[consumer %s] msg #%d @offset=%llu: %s...\n", consumer_id.c_str(), received,
                   static_cast<unsigned long long>(rec_offset), preview.c_str());
        }
    }

    auto end = std::chrono::steady_clock::now();
    double secs = std::chrono::duration<double>(end - start).count();
    printf("[consumer %s] read %d messages, %llu bytes, in %.3fs -> %.1f msg/s, %.1f KB/s. "
           "persisted offset=%llu\n",
           consumer_id.c_str(), received, static_cast<unsigned long long>(total_bytes), secs,
           secs > 0 ? received / secs : 0.0, secs > 0 ? (total_bytes / 1024.0) / secs : 0.0,
           static_cast<unsigned long long>(offset));
    close(fd);
    return 0;
}
