// Common constants, wire-protocol helpers and CRC32 shared by server and tools.
#pragma once

#include <cstdint>
#include <cstddef>
#include <string>
#include <vector>
#include <cstring>

namespace arc {

// On-disk / on-wire framing.
constexpr unsigned char SENTINEL = 0xC0;
constexpr unsigned char ESCAPE   = 0xDB;
constexpr unsigned char ESC_SENT = 0xDC; // stuffed 0xC0: 0xDB 0xDC
constexpr unsigned char ESC_ESC = 0xDD;  // stuffed 0xDB: 0xDB 0xDD
constexpr const char* MAGIC = "ARCV1";

// Wire commands (newline terminated).
constexpr const char* CMD_HELLO   = "HELLO 1";
constexpr const char* CMD_BATCH   = "BATCH";
constexpr const char* CMD_VOLUME  = "VOLUME";
constexpr const char* CMD_DATA    = "DATA";
constexpr const char* CMD_END_BATCH = "END_BATCH";
constexpr const char* CMD_NEXT    = "NEXT";
constexpr const char* CMD_BYE     = "BYE";
constexpr const char* CMD_SHUTDOWN = "SHUTDOWN";
constexpr const char* RESP_OK     = "OK";
constexpr const char* RESP_WAIT   = "WAIT";
constexpr const char* RESP_END    = "END";
constexpr const char* RESP_ERR    = "ERR";

// Locatable error kinds. A locatable error always carries both the global
// raw-stream offset and a volume-local position.
enum ErrKind : int {
    ERR_LENGTH = 1,  // internal length marker did not match the real body
    ERR_CRC    = 2,  // body checksum mismatch
    ERR_HEADER = 3,  // member header unparseable / header checksum bad
    ERR_TRUNC  = 4,  // member began but the batch ended before its trailer
    ERR_SYNC   = 5   // unrecoverable framing loss (defensive; not produced here)
};

inline const char* err_name(int kind) {
    switch (kind) {
        case ERR_LENGTH: return "LENGTH_MISMATCH";
        case ERR_CRC:    return "CHECKSUM";
        case ERR_HEADER: return "BAD_HEADER";
        case ERR_TRUNC:  return "TRUNCATED";
        case ERR_SYNC:   return "RESYNC";
        default:         return "UNKNOWN";
    }
}

// IEEE CRC32 (zlib polynomial), table-driven, incremental, no dependencies.
class Crc32 {
public:
    Crc32() { build_table(); crc_ = 0xFFFFFFFFu; }
    void update(const unsigned char* p, size_t n) {
        for (size_t i = 0; i < n; ++i)
            crc_ = table_[(crc_ ^ p[i]) & 0xFFu] ^ (crc_ >> 8);
    }
    uint32_t value() const { return crc_ ^ 0xFFFFFFFFu; }
private:
    static void build_table() {
        if (table_built_) return;
        for (uint32_t i = 0; i < 256; ++i) {
            uint32_t c = i;
            for (int k = 0; k < 8; ++k)
                c = (c & 1u) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
            table_[i] = c;
        }
        table_built_ = true;
    }
    uint32_t crc_;
    static uint32_t table_[256];
    static bool table_built_;
};

// SLIP-like byte stuffing: every 0xC0/0xDB in raw payload is escaped so a
// 0xC0 sentinel can only ever mark a true frame boundary. Length fields are
// therefore advisory; framing never trusts them.
inline void stuff(const std::vector<unsigned char>& in,
                  std::vector<unsigned char>& out) {
    out.reserve(out.size() + in.size() + in.size() / 32 + 2);
    for (unsigned char b : in) {
        if (b == SENTINEL) { out.push_back(ESCAPE); out.push_back(ESC_SENT); }
        else if (b == ESCAPE) { out.push_back(ESCAPE); out.push_back(ESC_ESC); }
        else out.push_back(b);
    }
}

// Fixed-width little-endian fields used inside member headers.
inline void put_u32(std::vector<unsigned char>& v, uint32_t x) {
    v.push_back((unsigned char)(x & 0xFF));
    v.push_back((unsigned char)((x >> 8) & 0xFF));
    v.push_back((unsigned char)((x >> 16) & 0xFF));
    v.push_back((unsigned char)((x >> 24) & 0xFF));
}
inline uint32_t get_u32(const unsigned char* p) {
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) |
           ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}
inline uint64_t get_u64(const unsigned char* p) {
    uint64_t r = 0;
    for (int i = 7; i >= 0; --i) r = (r << 8) | p[i];
    return r;
}
inline void put_u64(std::vector<unsigned char>& v, uint64_t x) {
    for (int i = 0; i < 8; ++i) v.push_back((unsigned char)((x >> (8 * i)) & 0xFF));
}

// Canonical, byte-identical receipt line used by both readers and the
// generator's manifest, so textual diff is a full correctness check.
inline std::string receipt_member(uint64_t seq, const std::string& name,
                                  uint64_t size, uint32_t crc) {
    char buf[64];
    snprintf(buf, sizeof(buf), "%llu MEMBER %s %llu %08x",
             (unsigned long long)seq, name.c_str(),
             (unsigned long long)size, (unsigned)crc);
    return std::string(buf);
}
inline std::string receipt_error(uint64_t seq, int kind, uint32_t volume,
                                 uint64_t vol_off, uint64_t global_off) {
    char buf[160];
    snprintf(buf, sizeof(buf),
             "%llu ERROR %s v%u:%llu g%llu",
             (unsigned long long)seq, err_name(kind), (unsigned)volume,
             (unsigned long long)vol_off, (unsigned long long)global_off);
    return std::string(buf);
}

} // namespace arc
