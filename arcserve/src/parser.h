// Streaming, resynchronizing archive parser.
//
// The parser never trusts length markers. Frames are delimited solely by
// 0xC0 sentinels, and every sentinel/escape byte inside a payload is stuffed,
// so the next frame boundary can always be located even when a member's
// declared length is wrong or a member is split across several volumes.
//
// Verified member bodies are streamed straight into the object store with a
// small buffer. Bodies belonging to bad/truncated frames are written (or
// skipped) but never referenced by any index entry, so no fragment of a
// rejected member can ever reach a reader.
#pragma once

#include "common.h"
#include <string>
#include <vector>
#include <cstdint>

namespace arc {

struct Entry {
    uint64_t seq = 0;            // archive order, shared by both readers
    bool is_member = false;      // true -> full verified member; false -> error
    // member fields
    std::string name;
    uint64_t size = 0;
    uint32_t crc = 0;
    uint64_t obj_off = 0;        // offset in object store file
    // error fields
    int err_kind = 0;
    uint64_t frame_off = 0;      // raw global stream offset of the frame
    uint32_t vol_index = 0;      // volume containing frame_off (filled by server)
    uint64_t vol_offset = 0;     // offset within that volume (filled by server)
};

class Parser {
public:
    explicit Parser(int obj_fd);

    // Feed an arbitrary chunk of raw archive bytes (may cross frames).
    // Newly produced entries are appended to entries().
    void feed(const unsigned char* data, size_t n);

    // Normal volume boundary. A healthy member spanning volumes keeps its
    // frame open and continues transparently in the next volume, so this does
    // not reset a frame in progress.
    void end_volume();

    // Volume boundary at which the current frame is known to be incomplete
    // (the member was cut off and will never be continued). The open frame
    // becomes a locatable TRUNCATED error; no body fragment is referenced.
    void end_volume_partial();

    // Called once after END_BATCH. A frame left open at the batch boundary
    // becomes a locatable TRUNCATED error instead of vanishing.
    void end_batch();

    std::vector<Entry>& mutable_entries() { return entries_; }
    uint64_t global_offset() const { return global_off_; }

private:
    enum State { HUNT, PAYLOAD };

    void start_frame();
    void push_decoded(unsigned char b);
    void end_frame();
    void flush_body();
    void emit_error(int kind);
    void emit_member();
    void reset_frame();

    int obj_fd_;
    State state_ = HUNT;
    bool esc_ = false;
    bool framing_bad_ = false;
    bool header_done_ = false;
    bool header_good_ = false;

    uint64_t global_off_ = 0;    // raw bytes consumed from the batch stream
    uint64_t frame_start_ = 0;
    uint64_t seq_ = 0;
    uint64_t obj_pos_ = 0;       // current append offset in object store
    uint64_t obj_start_ = 0;
    uint64_t body_size_ = 0;

    std::vector<unsigned char> hdr_;     // bounded by max header (~263 B)
    std::vector<unsigned char> body_buf_; // 64 KiB flush buffer
    Crc32 body_crc_;

    // parsed header fields
    uint64_t declared_len_ = 0;
    uint32_t declared_crc_ = 0;
    uint32_t name_len_ = 0;
    std::string name_;

    std::vector<Entry> entries_;
};

} // namespace arc
