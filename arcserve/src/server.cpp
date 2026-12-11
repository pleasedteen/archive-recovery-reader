// Single-process local archive reading service.
//
// One epoll reactor thread serves:
//   - one ingest connection streaming a whole batch over many volumes/chunks;
//   - any number of independent reader connections, each with its own cursor
//     (reconnectable), using long polling so entries can be consumed as soon
//     as they are verified, before ingestion finishes.
//
// All bulk bytes live in files. Heap holds only bounded buffers plus the
// small in-memory entry index, so RSS stays independent of member size.
#include "common.h"
#include "parser.h"

#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/epoll.h>
#include <sys/sendfile.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

namespace arc {
namespace {

constexpr size_t IO_CHUNK  = 256 * 1024;
constexpr int    EPOLL_MAX = 64;

struct Conn {
    int fd = -1;
    bool is_ingest = false;
    bool is_reader = false;
    bool admin = false;
    bool writing = false;        // currently draining outbuf/sendfile (EPOLLOUT)
    bool waiting = false;        // reader long-polling for the next entry
    bool closing = false;
    uint64_t cursor = 0;
    std::string inbuf;
    std::string outbuf;
    // ingest DATA-body state
    size_t data_need = 0;
    // sendfile state for streaming one member body
    bool sending_file = false;
    int  body_fd = -1;
    off_t body_off = 0;
    uint64_t body_left = 0;
};

struct VolRange { uint64_t start; uint32_t index; }; // sorted by start

class Server {
public:
    Server(const std::string& sock_path, const std::string& dir)
        : sock_path_(sock_path), dir_(dir) {}

    int run() {
        signal(SIGPIPE, SIG_IGN);
        if (setup_storage() || setup_listener() || setup_epoll()) return 1;
        loop();
        shutdown_all();
        return 0;
    }

private:
    std::string sock_path_, dir_;
    int listen_fd_ = -1, epfd_ = -1;
    int raw_fd_ = -1, obj_fd_ = -1;
    bool batch_ended_ = false, shutdown_requested_ = false;
    std::unique_ptr<Parser> parser_;
    std::vector<Conn*> conns_;
    std::vector<Conn*> waiters_;
    std::vector<VolRange> volumes_;

    // ---- setup -----------------------------------------------------------
    int setup_storage() {
        ::mkdir(dir_.c_str(), 0755);
        raw_fd_ = ::open((dir_ + "/raw.arc").c_str(),
                         O_RDWR | O_CREAT | O_TRUNC, 0644);
        obj_fd_ = ::open((dir_ + "/objects.bin").c_str(),
                         O_RDWR | O_CREAT | O_TRUNC, 0644);
        if (raw_fd_ < 0 || obj_fd_ < 0) { perror("open storage"); return 1; }
        parser_.reset(new Parser(obj_fd_));
        return 0;
    }

    int setup_listener() {
        ::unlink(sock_path_.c_str());
        listen_fd_ = ::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (listen_fd_ < 0) { perror("socket"); return 1; }
        sockaddr_un addr{};
        addr.sun_family = AF_UNIX;
        if (sock_path_.size() >= sizeof(addr.sun_path)) {
            fprintf(stderr, "socket path too long\n"); return 1;
        }
        strncpy(addr.sun_path, sock_path_.c_str(), sizeof(addr.sun_path) - 1);
        if (::bind(listen_fd_, (sockaddr*)&addr, sizeof(addr)) < 0) {
            perror("bind"); return 1;
        }
        if (::listen(listen_fd_, 16) < 0) { perror("listen"); return 1; }
        return 0;
    }

    int setup_epoll() {
        epfd_ = ::epoll_create1(EPOLL_CLOEXEC);
        if (epfd_ < 0) { perror("epoll_create1"); return 1; }
        epoll_event ev{};
        ev.events = EPOLLIN;
        ev.data.ptr = nullptr;
        if (::epoll_ctl(epfd_, EPOLL_CTL_ADD, listen_fd_, &ev) < 0) {
            perror("epoll_ctl listener"); return 1;
        }
        return 0;
    }

    void mod_events(Conn* c) {
        epoll_event ev;
        ev.events = EPOLLRDHUP | (c->writing ? EPOLLOUT : EPOLLIN);
        ev.data.ptr = c;
        ::epoll_ctl(epfd_, EPOLL_CTL_MOD, c->fd, &ev);
    }

    // ---- volume / offset location ---------------------------------------
    void locate(uint64_t global_off, uint32_t& vol, uint64_t& local) const {
        uint32_t v = 0; uint64_t start = 0;
        for (const auto& r : volumes_) {
            if (r.start <= global_off) { v = r.index; start = r.start; }
            else break;
        }
        vol = v; local = global_off - start;
    }

    void fill_locations() {
        for (Entry& e : parser_->mutable_entries()) {
            if (e.is_member) continue;
            locate(e.frame_off, e.vol_index, e.vol_offset);
        }
    }

    // ---- event loop ------------------------------------------------------
    void loop() {
        epoll_event events[EPOLL_MAX];
        while (true) {
            if (shutdown_requested_) break;
            int n = ::epoll_wait(epfd_, events, EPOLL_MAX, -1);
            if (n < 0) {
                if (errno == EINTR) continue;
                perror("epoll_wait"); break;
            }
            for (int i = 0; i < n; ++i) {
                void* ptr = events[i].data.ptr;
                uint32_t ev = events[i].events;
                if (ptr == nullptr) { accept_new(); continue; }
                Conn* c = (Conn*)ptr;
                if (ev & (EPOLLHUP | EPOLLERR)) {
                    if (peer_closed(c)) { close_conn(c); continue; }
                }
                if (ev & EPOLLRDHUP) {
                    if (peer_closed(c) && c->inbuf.empty() &&
                        c->outbuf.empty() && !c->sending_file) {
                        close_conn(c); continue;
                    }
                }
                if (c->writing && (ev & EPOLLOUT)) try_write(c);
                else if (!c->writing && (ev & EPOLLIN)) try_read(c);
                if (shutdown_requested_) break;
            }
        }
    }

    bool peer_closed(Conn* c) {
        char tmp;
        ssize_t r = ::recv(c->fd, &tmp, 1, MSG_PEEK | MSG_DONTWAIT);
        if (r == 0) return true;
        if (r < 0 && (errno == ECONNRESET || errno == ENOTCONN ||
                      errno == EPIPE)) return true;
        return false;
    }

    void accept_new() {
        while (true) {
            int fd = ::accept4(listen_fd_, nullptr, nullptr,
                               SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (fd < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) return;
                perror("accept4"); return;
            }
            Conn* c = new Conn();
            c->fd = fd;
            conns_.push_back(c);
            epoll_event ev{};
            ev.events = EPOLLIN | EPOLLRDHUP;
            ev.data.ptr = c;
            ::epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev);
        }
    }

    void close_conn(Conn* c) {
        remove_waiter(c);
        ::epoll_ctl(epfd_, EPOLL_CTL_DEL, c->fd, nullptr);
        ::close(c->fd);
        if (c->body_fd >= 0) ::close(c->body_fd);
        for (auto it = conns_.begin(); it != conns_.end(); ++it)
            if (*it == c) { conns_.erase(it); break; }
        delete c;
    }

    void remove_waiter(Conn* c) {
        if (!c->waiting) return;
        waiters_.erase(std::remove(waiters_.begin(), waiters_.end(), c),
                       waiters_.end());
        c->waiting = false;
    }

    // ---- reading ---------------------------------------------------------
    void try_read(Conn* c) {
        char chunk[IO_CHUNK];
        while (true) {
            ssize_t r = ::read(c->fd, chunk, sizeof(chunk));
            if (r > 0) {
                c->inbuf.append(chunk, (size_t)r);
                if (c->inbuf.size() > 16u * 1024 * 1024) {
                    fprintf(stderr, "client overrun\n"); close_conn(c); return;
                }
                continue;
            }
            if (r == 0) {
                if (c->inbuf.empty()) { close_conn(c); return; }
                break;
            }
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            close_conn(c); return;
        }
        if (c->is_ingest) process_ingest(c);
        else process_control(c);
    }

    // Ingest stream:
    //   line mode: BATCH / VOLUME n / DATA n / END_BATCH
    //   body mode: exactly data_need raw bytes following a DATA line
    void process_ingest(Conn* c) {
        while (true) {
            if (c->data_need > 0) {
                size_t take = std::min(c->data_need, c->inbuf.size());
                if (take == 0) return;
                const char* p = c->inbuf.data();
                write_all(raw_fd_, p, take);
                parser_->feed(reinterpret_cast<const unsigned char*>(p), take);
                c->inbuf.erase(0, take);
                c->data_need -= take;
                if (c->data_need == 0) {
                    fill_locations();
                    enqueue(c, "OK\n");
                    pump_waiters();
                }
                continue;
            }
            size_t nl = c->inbuf.find('\n');
            if (nl == std::string::npos) return;
            std::string line = c->inbuf.substr(0, nl);
            c->inbuf.erase(0, nl + 1);
            if (!line.empty() && line.back() == '\r') line.pop_back();
            if (!handle_ingest_line(c, line)) return;
        }
    }

    bool handle_ingest_line(Conn* c, const std::string& line) {
        if (line == "BATCH") {
            volumes_.push_back({0, 0});
            enqueue(c, "OK\n");
            return true;
        }
        if (line.rfind("VOLUME_PARTIAL", 0) == 0) {
            // The frame open at this boundary is incomplete: truncate it now.
            parser_->end_volume_partial();
            uint32_t idx = cur_volume_idx() + 1;
            size_t sp = line.find(' ');
            if (sp != std::string::npos)
                idx = (uint32_t)strtoul(line.c_str() + sp + 1, nullptr, 10);
            volumes_.push_back({parser_->global_offset(), idx});
            fill_locations();
            enqueue(c, "OK\n");
            pump_waiters();
            return true;
        }
        if (line.rfind("VOLUME", 0) == 0) {
            // Normal boundary: a member spanning volumes keeps its frame open.
            parser_->end_volume();
            uint32_t idx = cur_volume_idx() + 1;
            size_t sp = line.find(' ');
            if (sp != std::string::npos)
                idx = (uint32_t)strtoul(line.c_str() + sp + 1, nullptr, 10);
            volumes_.push_back({parser_->global_offset(), idx});
            fill_locations();
            enqueue(c, "OK\n");
            pump_waiters();
            return true;
        }
        if (line.rfind("DATA ", 0) == 0) {
            c->data_need = (size_t)strtoull(line.c_str() + 5, nullptr, 10);
            if (c->data_need == 0) enqueue(c, "OK\n");
            return true; // body bytes handled on next process_ingest pass
        }
        if (line == "END_BATCH") {
            parser_->end_batch();
            batch_ended_ = true;
            fill_locations();
            enqueue(c, "OK\n");
            pump_waiters();
            return true;
        }
        enqueue(c, "ERR ingest syntax\n");
        return true;
    }

    uint32_t cur_volume_idx() const {
        return volumes_.empty() ? 0 : volumes_.back().index;
    }

    void process_control(Conn* c) {
        size_t nl;
        while ((nl = c->inbuf.find('\n')) != std::string::npos) {
            std::string line = c->inbuf.substr(0, nl);
            c->inbuf.erase(0, nl + 1);
            if (!line.empty() && line.back() == '\r') line.pop_back();
            handle_control(c, line);
            if (std::find(conns_.begin(), conns_.end(), c) == conns_.end())
                return; // closed (BYE)
        }
    }

    void handle_control(Conn* c, const std::string& line) {
        if (line.rfind("HELLO", 0) == 0) {
            if (line.find("INGEST") != std::string::npos) c->is_ingest = true;
            else if (line.find("READER") != std::string::npos) {
                c->is_reader = true;
                size_t sp = line.rfind(' ');
                if (sp != std::string::npos) {
                    std::string tail = line.substr(sp + 1);
                    if (!tail.empty() && isdigit((unsigned char)tail[0]))
                        c->cursor = strtoull(tail.c_str(), nullptr, 10);
                }
            } else if (line.find("ADMIN") != std::string::npos) {
                c->admin = true;
            }
            enqueue(c, "OK\n");
            return;
        }
        if (c->is_ingest) {
            // HELLO arrived after some framing; route to ingest handler.
            handle_ingest_line(c, line);
            return;
        }
        if (c->is_reader) {
            if (line.rfind("NEXT", 0) == 0) {
                size_t sp = line.find(' ');
                if (sp != std::string::npos)
                    c->cursor = strtoull(line.c_str() + sp + 1, nullptr, 10);
                serve_next(c);
            } else if (line == "BYE") {
                enqueue(c, "OK\n");
                try_write(c);
                if (std::find(conns_.begin(), conns_.end(), c) != conns_.end())
                    close_conn(c);
            } else {
                enqueue(c, "ERR reader syntax\n");
            }
            return;
        }
        if (c->admin && line == "SHUTDOWN") {
            enqueue(c, "OK\n");
            try_write(c);
            shutdown_requested_ = true;
            return;
        }
        enqueue(c, "ERR unknown command\n");
    }

    // ---- readers ---------------------------------------------------------
    void serve_next(Conn* c) {
        auto& entries = parser_->mutable_entries();
        if (c->cursor < entries.size()) {
            send_entry(c, entries[(size_t)c->cursor]);
            ++c->cursor;
        } else if (batch_ended_) {
            enqueue(c, "END\n");
        } else {
            remove_waiter(c);
            c->waiting = true;
            waiters_.push_back(c); // long poll: reply when parser advances
        }
    }

    void pump_waiters() {
        auto& entries = parser_->mutable_entries();
        std::vector<Conn*> still;
        for (Conn* c : waiters_) {
            if (c->cursor < entries.size()) {
                c->waiting = false;
                send_entry(c, entries[(size_t)c->cursor]);
                ++c->cursor;
            } else if (batch_ended_) {
                c->waiting = false;
                enqueue(c, "END\n");
            } else {
                still.push_back(c);
            }
        }
        waiters_.swap(still);
    }

    void send_entry(Conn* c, const Entry& e) {
        if (!e.is_member) {
            char head[256];
            int h = snprintf(head, sizeof(head),
                "ERROR %d %u %llu %llu\n",
                e.err_kind, e.vol_index,
                (unsigned long long)e.vol_offset,
                (unsigned long long)e.frame_off);
            enqueue(c, std::string(head, (size_t)h));
            return;
        }
        // Length-framed member: header line, name (fixed width), then exactly
        // size body bytes streamed with sendfile. No end marker is needed.
        char head[512];
        int h = snprintf(head, sizeof(head),
            "MEMBER %u %llu %08x\n",
            (unsigned)e.name.size(),
            (unsigned long long)e.size, (unsigned)e.crc);
        enqueue(c, std::string(head, (size_t)h));
        enqueue(c, e.name);
        enqueue(c, "\n");
        int fd = ::open((dir_ + "/objects.bin").c_str(), O_RDONLY);
        if (fd < 0) { perror("open body"); _exit(1); }
        c->sending_file = true;
        c->body_fd = fd;
        c->body_off = (off_t)e.obj_off;
        c->body_left = e.size;
    }

    // ---- writing ---------------------------------------------------------
    void enqueue(Conn* c, const std::string& s) {
        c->outbuf.append(s);
        if (!c->writing) { c->writing = true; mod_events(c); }
    }

    void try_write(Conn* c) {
        while (!c->outbuf.empty()) {
            ssize_t w = ::send(c->fd, c->outbuf.data(),
                               std::min(c->outbuf.size(), IO_CHUNK),
                               MSG_NOSIGNAL);
            if (w > 0) { c->outbuf.erase(0, (size_t)w); continue; }
            if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
            close_conn(c); return;
        }
        if (c->sending_file) {
            while (c->body_left) {
                ssize_t w = ::sendfile(c->fd, c->body_fd, &c->body_off,
                                       std::min<uint64_t>(c->body_left, 1u << 20));
                if (w > 0) { c->body_left -= (uint64_t)w; continue; }
                if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
                close_conn(c); return;
            }
            ::close(c->body_fd);
            c->body_fd = -1;
            c->sending_file = false;
        }
        // Everything queued (including TRAILER) is now on the wire.
        c->writing = false;
        mod_events(c);
    }

    static void write_all(int fd, const char* p, size_t n) {
        while (n) {
            ssize_t w = ::write(fd, p, n);
            if (w <= 0) { perror("spool write"); _exit(1); }
            p += w; n -= (size_t)w;
        }
    }

    void shutdown_all() {
        for (Conn* c : conns_) {
            ::epoll_ctl(epfd_, EPOLL_CTL_DEL, c->fd, nullptr);
            ::close(c->fd);
            if (c->body_fd >= 0) ::close(c->body_fd);
            delete c;
        }
        conns_.clear();
        if (listen_fd_ >= 0) ::close(listen_fd_);
        if (raw_fd_ >= 0) ::close(raw_fd_);
        if (obj_fd_ >= 0) ::close(obj_fd_);
        if (epfd_ >= 0) ::close(epfd_);
        ::unlink(sock_path_.c_str());
        report_rss();
    }

    static void report_rss() {
        FILE* f = ::fopen("/proc/self/status", "r");
        if (!f) return;
        char line[256];
        while (fgets(line, sizeof(line), f))
            if (strncmp(line, "VmHWM:", 6) == 0) {
                fprintf(stderr, "[server] peak resident set (VmHWM):%s", line + 6);
                break;
            }
        ::fclose(f);
    }
};

} // namespace
} // namespace arc

int server_main(int argc, char** argv) {
    if (argc < 4 || std::string(argv[1]) != "serve") {
        fprintf(stderr, "usage: arc serve <socket> <datadir>\n");
        return 2;
    }
    arc::Server srv(argv[2], argv[3]);
    return srv.run();
}
