#include "parser.h"

#include <unistd.h>
#include <cstring>
#include <cstdio>

namespace arc {

static constexpr size_t BODY_FLUSH = 64 * 1024;
static constexpr uint32_t MAX_NAME_LEN = 1024;
// magic(5) + declared_len(8) + declared_crc(4) + name_len(4) + header_crc(4)
static constexpr size_t FIXED_HDR = 25;
static constexpr size_t NAME_LEN_OFF = 17;

Parser::Parser(int obj_fd) : obj_fd_(obj_fd), body_crc_() {
    body_buf_.reserve(BODY_FLUSH);
}

void Parser::start_frame() {
    frame_start_ = global_off_ - 1; // offset of the opening sentinel
    esc_ = false;
    framing_bad_ = false;
    header_done_ = false;
    header_good_ = false;
    declared_len_ = 0;
    declared_crc_ = 0;
    name_len_ = 0;
    name_.clear();
    hdr_.clear();
    body_size_ = 0;
    obj_start_ = obj_pos_;
    body_buf_.clear();
    body_crc_ = Crc32();
}

void Parser::reset_frame() {
    state_ = HUNT;
    esc_ = false;
    framing_bad_ = false;
    header_done_ = false;
    header_good_ = false;
    hdr_.clear();
    body_buf_.clear();
    name_.clear();
}

void Parser::flush_body() {
    if (body_buf_.empty()) return;
    const unsigned char* p = body_buf_.data();
    size_t left = body_buf_.size();
    while (left) {
        ssize_t w = ::write(obj_fd_, p, left);
        if (w <= 0) { perror("object write"); _exit(1); }
        p += w; left -= (size_t)w; obj_pos_ += (uint64_t)w;
    }
    body_buf_.clear();
}

void Parser::push_decoded(unsigned char b) {
    if (!header_done_) {
        hdr_.push_back(b);
        if (hdr_.size() == NAME_LEN_OFF + 4) {
            name_len_ = get_u32(&hdr_[NAME_LEN_OFF]);
            if (memcmp(hdr_.data(), MAGIC, 5) != 0 || name_len_ > MAX_NAME_LEN) {
                framing_bad_ = true;
                header_done_ = true;  // rest of frame treated as (dropped) body
                header_good_ = false;
                hdr_.clear();
            }
        } else if (hdr_.size() >= FIXED_HDR + name_len_) {
            // Full header present: fixed fields, name, header CRC.
            size_t total = FIXED_HDR + name_len_;
            uint32_t want = get_u32(&hdr_[total - 4]);
            Crc32 hc; hc.update(hdr_.data(), total - 4);
            if (hc.value() != want) {
                framing_bad_ = true;
                header_done_ = true;
                header_good_ = false;
                hdr_.clear();
            } else {
                declared_len_ = get_u64(&hdr_[5]);
                declared_crc_ = get_u32(&hdr_[13]);
                name_.assign(reinterpret_cast<const char*>(&hdr_[21]), name_len_);
                header_done_ = true;
                header_good_ = true;
                hdr_.clear();
                obj_start_ = obj_pos_; // body bytes start here
            }
        }
        return;
    }
    ++body_size_;
    body_crc_.update(&b, 1);
    if (header_good_) {
        body_buf_.push_back(b);
        if (body_buf_.size() >= BODY_FLUSH) flush_body();
    }
}

void Parser::emit_error(int kind) {
    Entry e;
    e.seq = seq_++;
    e.is_member = false;
    e.err_kind = kind;
    e.frame_off = frame_start_;
    entries_.push_back(std::move(e));
}

void Parser::emit_member() {
    flush_body();
    Entry e;
    e.seq = seq_++;
    e.is_member = true;
    e.name = name_;
    e.size = body_size_;
    e.crc = body_crc_.value();
    e.obj_off = obj_start_;
    entries_.push_back(std::move(e));
}

void Parser::end_frame() {
    flush_body();
    if (!header_done_ || !header_good_ || framing_bad_) {
        // Header unparseable / bad, or framing damaged: only a locatable
        // error is delivered. body_buf_ was either never filled (bad header)
        // or just flushed to disk without being referenced.
        body_buf_.clear();
        int kind = ERR_HEADER;
        if (header_good_ && framing_bad_) kind = ERR_CRC;
        emit_error(kind);
        reset_frame();
        return;
    }
    if (body_size_ != declared_len_) {
        // Closed frame whose internal length marker does not match the real
        // (fully received) body. The marker is advisory and untrusted.
        emit_error(ERR_LENGTH);
    } else if (body_crc_.value() != declared_crc_) {
        emit_error(ERR_CRC);
    } else {
        emit_member();
    }
    reset_frame();
}

void Parser::feed(const unsigned char* data, size_t n) {
    for (size_t i = 0; i < n; ++i) {
        unsigned char b = data[i];
        ++global_off_;
        if (state_ == HUNT) {
            if (b == SENTINEL) { state_ = PAYLOAD; start_frame(); }
            // stray inter-frame bytes: framing tolerates and skips them
            continue;
        }
        // PAYLOAD
        if (esc_) {
            esc_ = false;
            if (b == ESC_SENT)       { push_decoded(SENTINEL); continue; }
            if (b == ESC_ESC)        { push_decoded(ESCAPE);   continue; }
            framing_bad_ = true;     // invalid escape: frame cannot be trusted
            continue;
        }
        if (b == ESCAPE) { esc_ = true; continue; }
        if (b == SENTINEL) {
            // Empty frame (stream terminator or back-to-back sentinels): the
            // frame has no decoded content, so emit nothing and go back to
            // HUNT; the next sentinel opens the real next frame.
            bool empty = !header_done_ && hdr_.empty() && body_size_ == 0;
            if (empty) {
                reset_frame(); // state_ -> HUNT
                continue;
            }
            // One sentinel both closes this frame and opens the next one.
            end_frame();
            state_ = PAYLOAD;
            start_frame();
            continue;
        }
        push_decoded(b);
    }
}

void Parser::end_volume() {
    // Normal boundary: a healthy member spanning volumes keeps its frame open
    // and simply resumes in the next volume. Nothing to do here.
}

void Parser::end_volume_partial() {
    if (state_ != PAYLOAD) return;
    // The collector declared this frame incomplete at the volume boundary.
    // Flush any buffered bytes without referencing them and emit a locatable
    // TRUNCATED error, so the next volume starts cleanly.
    flush_body();
    body_buf_.clear();
    emit_error(ERR_TRUNC);
    reset_frame();
}

void Parser::end_batch() {
    if (state_ != PAYLOAD) return;
    // An open frame with no decoded content is the residue of a stream
    // terminator / adjacent sentinels, not a real member: ignore it.
    if (!header_done_ && hdr_.empty() && body_size_ == 0) {
        reset_frame();
        return;
    }
    // A frame with content still open when the batch ends can never be
    // completed: flush its bytes without referencing them and report TRUNC.
    flush_body();
    body_buf_.clear();
    emit_error(ERR_TRUNC);
    reset_frame();
}

} // namespace arc
