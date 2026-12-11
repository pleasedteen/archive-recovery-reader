// `arc gen`: builds a self-contained local batch for replay.
//
// Output directory contains:
//   vol-0000.arc, vol-0001.arc, ...  archive volumes (frame stream)
//   manifest.txt                     expected entries, one per line, in order
//
// The generator deliberately:
//   * rotates volumes at byte thresholds, including in the middle of members;
//   * includes length-marker, checksum and header corruption;
//   * ends one volume inside an unterminated member (truncation), then
//     continues with healthy members in subsequent volumes.
//
// All member bodies are deterministic (xorshift64 + per-member seed), so both
// readers and the manifest can be compared byte for byte.
#include "common.h"

#include <sys/stat.h>
#include <unistd.h>

#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <string>
#include <vector>

namespace {

uint64_t rng_state;
uint64_t xrng() {
    uint64_t x = rng_state;
    x ^= x << 13; x ^= x >> 7; x ^= x << 17;
    rng_state = x;
    return x;
}

void fill_body(std::vector<unsigned char>& out, size_t n, uint64_t seed) {
    out.resize(n);
    rng_state = seed;
    size_t i = 0;
    while (i < n) {
        uint64_t v = xrng();
        size_t take = std::min<size_t>(8, n - i);
        memcpy(out.data() + i, &v, take);
        i += take;
    }
}

// Complete unescaped frame payload, then SLIP-stuffed with sentinels.
std::vector<unsigned char> build_frame(const std::string& name,
                                       const std::vector<unsigned char>& body,
                                       uint64_t declared_len,
                                       uint32_t declared_crc) {
    std::vector<unsigned char> raw;
    raw.insert(raw.end(), arc::MAGIC, arc::MAGIC + 5);
    arc::put_u64(raw, declared_len);
    arc::put_u32(raw, declared_crc);
    arc::put_u32(raw, (uint32_t)name.size());
    raw.insert(raw.end(), name.begin(), name.end());
    arc::Crc32 hc;
    hc.update(raw.data(), raw.size());
    arc::put_u32(raw, hc.value());
    raw.insert(raw.end(), body.begin(), body.end());

    std::vector<unsigned char> framed;
    framed.push_back(arc::SENTINEL); // single opening sentinel marks frame start
    arc::stuff(raw, framed);         // stuffing guarantees no bare 0xC0 inside
    return framed;
}

struct PlanItem {
    std::string name;
    size_t size;
    int corrupt; // 0 good, 1 length, 2 crc, 3 header, 4 truncate
};

struct Rec {
    uint64_t seq;
    bool is_member;
    int kind;
    std::string name;
    uint64_t size;
    uint32_t crc;
    uint64_t global; // frame start offset (errors only)
};

} // namespace

int gen_main(int argc, char** argv) {
    if (argc < 4) {
        fprintf(stderr, "usage: arc gen <outdir> <target-mib>\n");
        return 2;
    }
    std::string outdir = argv[2];
    uint64_t target_mib = strtoull(argv[3], nullptr, 10);
    if (target_mib == 0) target_mib = 192;
    ::mkdir(outdir.c_str(), 0755);

    const uint64_t MiB = 1024 * 1024;

    // ---- member plan -----------------------------------------------------
    std::vector<PlanItem> plan;
    uint64_t total = 0;
    auto add = [&](size_t size, int corrupt) {
        char name[64];
        snprintf(name, sizeof(name), "member-%04zu.bin", plan.size());
        plan.push_back({name, size, corrupt});
        total += size;
    };
    // Scale member sizes with the target so small smoke runs stay small,
    // while the full 192 MiB run still includes the 80 MiB maximum member.
    double scale = (double)(target_mib * MiB) / (192.0 * MiB);
    auto mib = [&](double m) -> size_t {
        size_t v = (size_t)(m * MiB * scale);
        return v;
    };
    add(mib(80), 0);   // maximum member (at full scale), healthy
    add(mib(20), 1);   // length marker lies
    add(mib(12), 0);
    add(mib(8),  2);   // checksum mismatch
    add(mib(40), 0);
    add(mib(16), 3);   // damaged header
    add(mib(7),  0);
    add(mib(5),  4);   // truncated across a volume end
    add(mib(3),  0);
    add(mib(1),  0);
    add(0, 0);          // empty member
    add(256, 0);
    add(1024, 0);
    size_t fill_sizes[] = {mib(2), mib(4), 1024u * 1024u, 512u * 1024u, mib(3)};
    while (total < target_mib * MiB) {
        size_t pick = fill_sizes[plan.size() % 5];
        if (pick == 0) pick = 4096;
        if (total + pick > target_mib * MiB) pick = (size_t)(target_mib * MiB - total);
        if (pick == 0) break;
        add(pick, 0);
    }

    // ---- encode into volumes --------------------------------------------
    const size_t ROTATE = 4 * MiB;
    auto vol_name = [&](uint32_t v) {
        char b[256]; snprintf(b, sizeof(b), "%s/vol-%04u.arc", outdir.c_str(), v);
        return std::string(b);
    };

    uint32_t vol = 0;
    size_t vol_bytes = 0;
    uint64_t global_off = 0;
    std::vector<uint64_t> vol_starts{0};
    std::ofstream out(vol_name(0), std::ios::binary);

    auto rotate = [&]() {
        out.close();
        ++vol;
        vol_bytes = 0;
        vol_starts.push_back(global_off);
        out.open(vol_name(vol), std::ios::binary);
    };
    auto emit = [&](const unsigned char* p, size_t n) {
        while (n) {
            if (vol_bytes >= ROTATE) rotate();
            size_t take = std::min(ROTATE - vol_bytes, n);
            out.write((const char*)p, (std::streamsize)take);
            p += take; n -= take; vol_bytes += take; global_off += take;
        }
    };

    std::vector<Rec> recs;
    std::vector<uint32_t> partial_boundaries; // volume idx ending in open frame
    uint64_t seq = 0;
    for (const PlanItem& item : plan) {
        std::vector<unsigned char> body;
        fill_body(body, item.size, 0x1000 + (uint64_t)item.size * 7 + 13);

        arc::Crc32 bc; bc.update(body.data(), body.size());
        uint32_t real_crc = bc.value();
        uint64_t declared_len = item.size;
        uint32_t declared_crc = real_crc;
        if (item.corrupt == 1) declared_len = item.size + 137;
        if (item.corrupt == 2) declared_crc = real_crc ^ 0xDEADBEEFu;

        if (seq % 7 == 3 && vol_bytes > 4096) rotate(); // force cross-volume frames

        uint64_t frame_global = global_off;
        auto frame = build_frame(item.name, body, declared_len, declared_crc);
        if (item.corrupt == 3) frame[1] ^= 0x01; // corrupt the magic byte (not a stuffing byte) -> BAD_HEADER

        if (item.corrupt == 4) {
            // Truncated member: emit a stuffed prefix (opening sentinel plus
            // partial header/body) with NO closing sentinel, then end the
            // volume. The frame stays open across the boundary; the ingest
            // client signals this with VOLUME_PARTIAL, so the parser reports
            // a locatable TRUNCATED error instead of waiting for more bytes.
            // The next volume opens with a fresh healthy frame.
            size_t prefix = frame.size() / 2;
            emit(frame.data(), prefix);
            uint32_t ended_vol = vol; // volume that contains the partial frame
            rotate();
            partial_boundaries.push_back(ended_vol);
            recs.push_back({seq, false, arc::ERR_TRUNC, "", 0, 0, frame_global});
            ++seq;
            continue;
        }

        emit(frame.data(), frame.size());
        if (item.corrupt == 0)
            recs.push_back({seq, true, 0, item.name, item.size, real_crc, 0});
        else
            recs.push_back({seq, false, item.corrupt == 1 ? arc::ERR_LENGTH
                              : item.corrupt == 2 ? arc::ERR_CRC
                              : arc::ERR_HEADER,
                              "", 0, 0, frame_global});
        ++seq;
    }
    // Stream terminator: a bare sentinel closes the final frame so a healthy
    // last member is not mistaken for a truncation. (Truncated frames are
    // already closed out by VOLUME_PARTIAL and never reach here open.)
    {
        unsigned char term = arc::SENTINEL;
        emit(&term, 1);
    }
    out.close();

    // Marker for the ingest client: volume indices whose last frame is an
    // unclosed (truncated) member. The client sends VOLUME_PARTIAL there.
    {
        std::ofstream pm(outdir + "/partial.txt", std::ios::binary);
        for (uint32_t v : partial_boundaries) pm << v << '\n';
    }

    // ---- manifest with resolved locators --------------------------------
    auto locate = [&](uint64_t g, uint32_t& vidx, uint64_t& local) {
        vidx = 0; uint64_t start = 0;
        for (size_t i = 0; i < vol_starts.size(); ++i)
            if (vol_starts[i] <= g) { vidx = (uint32_t)i; start = vol_starts[i]; }
        local = g - start;
    };

    std::ofstream mout(outdir + "/manifest.txt", std::ios::binary);
    for (const Rec& r : recs) {
        std::string line;
        if (r.is_member)
            line = arc::receipt_member(r.seq, r.name, r.size, r.crc);
        else {
            uint32_t vidx; uint64_t local;
            locate(r.global, vidx, local);
            line = arc::receipt_error(r.seq, r.kind, vidx, local, r.global);
        }
        // Receipt format uses single spaces; normalize any accidental tabs.
        for (char& ch : line) if (ch == '\t') ch = ' ';
        mout << line << '\n';
    }
    fprintf(stderr, "[gen] %zu entries, %u volumes, %" PRIu64
            " encoded bytes (target %" PRIu64 " MiB bodies) in %s\n",
            recs.size(), vol + 1, global_off, target_mib, outdir.c_str());
    return 0;
}
