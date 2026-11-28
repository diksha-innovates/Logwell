#pragma once
#include <cstdio>
#include <cstdint>
#include <string>
#include <vector>
#include <mutex>
#include <algorithm>
#include <dirent.h>
#include <sys/stat.h>
#include "protocol.h"

namespace logwell {

// On-disk record format inside a segment file:
//   [4 bytes length (BE)][payload bytes]
// Segment file naming: seg_<start_offset padded to 20 digits>.log
// <start_offset> is the cumulative logical byte offset (across all segments
// of the topic) of the first byte of that segment file.

inline std::string segment_path(const std::string& dir, uint64_t start_offset) {
    char buf[64];
    snprintf(buf, sizeof(buf), "/seg_%020llu.log",
              static_cast<unsigned long long>(start_offset));
    return dir + buf;
}

inline bool parse_segment_name(const std::string& fname, uint64_t& start_offset) {
    if (fname.size() != 4 + 20 + 4) return false; // "seg_" + 20 digits + ".log"
    if (fname.substr(0, 4) != "seg_" || fname.substr(fname.size() - 4) != ".log") return false;
    start_offset = std::stoull(fname.substr(4, 20));
    return true;
}

// Lists all segment start offsets for a topic dir, sorted ascending.
inline std::vector<uint64_t> list_segments(const std::string& dir) {
    std::vector<uint64_t> result;
    DIR* d = opendir(dir.c_str());
    if (!d) return result;
    struct dirent* ent;
    while ((ent = readdir(d)) != nullptr) {
        std::string name = ent->d_name;
        uint64_t off;
        if (parse_segment_name(name, off)) result.push_back(off);
    }
    closedir(d);
    std::sort(result.begin(), result.end());
    return result;
}

inline void ensure_dir(const std::string& dir) {
    mkdir(dir.c_str(), 0755);
}

// A TopicLog manages the append-only, size-rotated segment files for one topic.
// Thread-safety: append() is protected by an internal mutex. Reads are done by
// callers opening files directly (safe because segments are immutable once
// sealed by rotation, and the active segment only grows).
class TopicLog {
public:
    TopicLog(std::string base_dir, std::string topic, uint64_t max_segment_bytes)
        : dir_(base_dir + "/" + topic), max_segment_bytes_(max_segment_bytes) {
        ensure_dir(base_dir);
        ensure_dir(dir_);
        auto segs = list_segments(dir_);
        if (segs.empty()) {
            cur_start_ = 0;
            open_new_segment(0);
        } else {
            cur_start_ = segs.back();
            std::string path = segment_path(dir_, cur_start_);
            fp_ = fopen(path.c_str(), "ab");
            struct stat st;
            stat(path.c_str(), &st);
            cur_size_ = static_cast<uint64_t>(st.st_size);
        }
    }

    ~TopicLog() {
        if (fp_) fclose(fp_);
    }

    const std::string& dir() const { return dir_; }

    // Appends one record, rotating the segment if needed. Returns the logical
    // offset at which the record was written (start of its 4-byte length prefix).
    uint64_t append(const uint8_t* payload, uint32_t len) {
        std::lock_guard<std::mutex> lk(mu_);
        uint64_t record_bytes = 4ull + len;
        if (cur_size_ > 0 && cur_size_ + record_bytes > max_segment_bytes_) {
            fclose(fp_);
            fp_ = nullptr;
            open_new_segment(cur_start_ + cur_size_);
        }
        uint64_t offset = cur_start_ + cur_size_;
        uint8_t hdr[4];
        write_u32(hdr, len);
        fwrite(hdr, 1, 4, fp_);
        fwrite(payload, 1, len, fp_);
        fflush(fp_);
        cur_size_ += record_bytes;
        return offset;
    }

    uint64_t current_logical_size() {
        std::lock_guard<std::mutex> lk(mu_);
        return cur_start_ + cur_size_;
    }

private:
    void open_new_segment(uint64_t start_offset) {
        cur_start_ = start_offset;
        cur_size_ = 0;
        std::string path = segment_path(dir_, cur_start_);
        fp_ = fopen(path.c_str(), "ab");
    }

    std::string dir_;
    uint64_t max_segment_bytes_;
    std::mutex mu_;
    FILE* fp_ = nullptr;
    uint64_t cur_start_ = 0;
    uint64_t cur_size_ = 0;
};

} // namespace logwell
