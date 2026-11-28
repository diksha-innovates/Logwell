// Logwell producer: connects to the broker and streams records for a topic.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include "protocol.h"

using namespace logwell;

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
    int count = 1000;
    int payload_size = 128;
    std::string producer_id = "p1";

    for (int i = 1; i < argc; i++) {
        std::string a = argv[i];
        if (a == "--host" && i + 1 < argc) host = argv[++i];
        else if (a == "--port" && i + 1 < argc) port = std::atoi(argv[++i]);
        else if (a == "--topic" && i + 1 < argc) topic = argv[++i];
        else if (a == "--count" && i + 1 < argc) count = std::atoi(argv[++i]);
        else if (a == "--size" && i + 1 < argc) payload_size = std::atoi(argv[++i]);
        else if (a == "--id" && i + 1 < argc) producer_id = argv[++i];
    }

    int fd = connect_to(host, port);
    std::string hdr_line = "PRODUCE " + topic + "\n";
    send_all(fd, hdr_line.data(), hdr_line.size());

    std::vector<char> filler(payload_size > 32 ? payload_size : 32, 'x');

    auto start = std::chrono::steady_clock::now();
    uint64_t total_bytes = 0;
    for (int i = 0; i < count; i++) {
        char header[64];
        int hlen = snprintf(header, sizeof(header), "%s|seq=%d|", producer_id.c_str(), i);
        std::string record(header, hlen);
        int remaining = payload_size - hlen;
        if (remaining > 0) record.append(filler.data(), remaining);
        else remaining = 0;

        uint32_t len = static_cast<uint32_t>(record.size());
        uint8_t len_buf[4];
        write_u32(len_buf, len);
        if (!send_all(fd, len_buf, 4) || !send_all(fd, record.data(), record.size())) {
            fprintf(stderr, "producer %s: send failed at seq=%d\n", producer_id.c_str(), i);
            break;
        }
        total_bytes += 4 + len;
    }
    auto end = std::chrono::steady_clock::now();
    double secs = std::chrono::duration<double>(end - start).count();
    printf("[producer %s] sent %d messages, %llu bytes, in %.3fs -> %.1f msg/s, %.1f KB/s\n",
           producer_id.c_str(), count, static_cast<unsigned long long>(total_bytes), secs,
           secs > 0 ? count / secs : 0.0, secs > 0 ? (total_bytes / 1024.0) / secs : 0.0);
    close(fd);
    return 0;
}
