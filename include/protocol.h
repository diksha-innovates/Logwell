#pragma once
#include <cstdint>
#include <cstring>
#include <string>
#include <stdexcept>
#include <unistd.h>
#include <sys/socket.h>

// Logwell wire protocol helpers.
// All multi-byte integers are big-endian on the wire.

namespace logwell {

inline void write_u32(uint8_t* buf, uint32_t v) {
    buf[0] = (v >> 24) & 0xFF;
    buf[1] = (v >> 16) & 0xFF;
    buf[2] = (v >> 8) & 0xFF;
    buf[3] = v & 0xFF;
}

inline uint32_t read_u32(const uint8_t* buf) {
    return (uint32_t(buf[0]) << 24) | (uint32_t(buf[1]) << 16) |
           (uint32_t(buf[2]) << 8) | uint32_t(buf[3]);
}

inline void write_u64(uint8_t* buf, uint64_t v) {
    for (int i = 0; i < 8; i++) buf[i] = (v >> (56 - 8 * i)) & 0xFF;
}

inline uint64_t read_u64(const uint8_t* buf) {
    uint64_t v = 0;
    for (int i = 0; i < 8; i++) v = (v << 8) | buf[i];
    return v;
}

// Reads exactly n bytes from fd into buf. Returns false on EOF/error before n bytes read.
inline bool recv_all(int fd, void* buf, size_t n) {
    size_t got = 0;
    uint8_t* p = static_cast<uint8_t*>(buf);
    while (got < n) {
        ssize_t r = ::recv(fd, p + got, n - got, 0);
        if (r <= 0) return false;
        got += static_cast<size_t>(r);
    }
    return true;
}

// Writes exactly n bytes to fd. Returns false on error.
inline bool send_all(int fd, const void* buf, size_t n) {
    size_t sent = 0;
    const uint8_t* p = static_cast<const uint8_t*>(buf);
    while (sent < n) {
        ssize_t r = ::send(fd, p + sent, n - sent, 0);
        if (r <= 0) return false;
        sent += static_cast<size_t>(r);
    }
    return true;
}

// Reads a single '\n'-terminated line (without the newline). Returns false on EOF/error.
inline bool recv_line(int fd, std::string& out, size_t max_len = 4096) {
    out.clear();
    char c;
    while (out.size() < max_len) {
        ssize_t r = ::recv(fd, &c, 1, 0);
        if (r <= 0) return false;
        if (c == '\n') return true;
        if (c != '\r') out.push_back(c);
    }
    return true;
}

constexpr uint32_t MAX_RECORD_SIZE = 64 * 1024 * 1024; // 64MB sanity cap

} // namespace logwell
