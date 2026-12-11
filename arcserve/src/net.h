// Blocking Unix-domain socket helpers used by the command-line tools.
#pragma once

#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <string>

namespace arc {

class LineSock {
public:
    bool connect(const std::string& path) {
        fd_ = ::socket(AF_UNIX, SOCK_STREAM, 0);
        if (fd_ < 0) { perror("socket"); return false; }
        sockaddr_un addr{};
        addr.sun_family = AF_UNIX;
        if (path.size() >= sizeof(addr.sun_path)) return false;
        strncpy(addr.sun_path, path.c_str(), sizeof(addr.sun_path) - 1);
        if (::connect(fd_, (sockaddr*)&addr, sizeof(addr)) < 0) {
            perror("connect"); return false;
        }
        return true;
    }
    void close() { if (fd_ >= 0) { ::close(fd_); fd_ = -1; } }
    int fd() const { return fd_; }

    bool send_all(const void* p, size_t n) {
        const char* q = (const char*)p;
        while (n) {
            ssize_t w = ::send(fd_, q, n, MSG_NOSIGNAL);
            if (w <= 0) { perror("send"); return false; }
            q += w; n -= (size_t)w;
        }
        return true;
    }
    bool send_line(const std::string& s) {
        std::string t = s + "\n";
        return send_all(t.data(), t.size());
    }

    // Read one line (without trailing newline). Returns false on EOF/error.
    bool recv_line(std::string& out) {
        out.clear();
        while (true) {
            if (pos_ < buf_.size()) {
                char ch = buf_[pos_++];
                if (ch == '\n') {
                    if (!out.empty() && out.back() == '\r') out.pop_back();
                    return true;
                }
                out.push_back(ch);
                continue;
            }
            ssize_t r = ::recv(fd_, scratch_, sizeof(scratch_), 0);
            if (r <= 0) return false;
            buf_.assign(scratch_, scratch_ + r);
            pos_ = 0;
        }
    }

    bool expect(const std::string& want) {
        std::string got;
        if (!recv_line(got)) { fprintf(stderr, "expected %s, connection closed\n", want.c_str()); return false; }
        if (got != want) { fprintf(stderr, "protocol error: got '%s', want '%s'\n", got.c_str(), want.c_str()); return false; }
        return true;
    }

    // Read exactly n bytes into caller-provided buffer (streamed, small chunks).
    bool recv_exact(char* p, size_t n) {
        while (n) {
            if (pos_ < buf_.size()) {
                size_t take = std::min(n, buf_.size() - pos_);
                memcpy(p, buf_.data() + pos_, take);
                pos_ += take; p += take; n -= take;
                continue;
            }
            ssize_t r = ::recv(fd_, scratch_, sizeof(scratch_), 0);
            if (r <= 0) return false;
            buf_.assign(scratch_, scratch_ + r);
            pos_ = 0;
        }
        return true;
    }

    // Drain exactly n bytes while running a callback on each chunk (no body
    // accumulation in memory), used for streaming members to disk / hashing.
    template <class F>
    bool recv_stream(size_t n, F&& on_chunk) {
        char chunk[64 * 1024];
        while (n) {
            size_t take = std::min(n, sizeof(chunk));
            if (!recv_exact(chunk, take)) return false;
            on_chunk(chunk, take);
            n -= take;
        }
        return true;
    }

private:
    int fd_ = -1;
    char scratch_[64 * 1024];
    std::string buf_;
    size_t pos_ = 0;
};

} // namespace arc
