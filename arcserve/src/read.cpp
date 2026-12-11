// `arc read`: independent, reconnectable archive reader.
//
// A reader owns a cursor (the next entry sequence number). It is persisted to
// a file, so a paused/killed reader can reconnect later and continue from the
// exact same position. Members are streamed in fixed small chunks; the full
// body is never held in memory, which keeps RSS bounded even for 80 MiB
// members.
#include "common.h"
#include "net.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

namespace {

uint64_t load_cursor(const std::string& path) {
    FILE* f = ::fopen(path.c_str(), "r");
    if (!f) return 0;
    uint64_t c = 0;
    if (fscanf(f, "%" SCNu64, &c) != 1) c = 0;
    ::fclose(f);
    return c;
}
void save_cursor(const std::string& path, uint64_t c) {
    FILE* f = ::fopen(path.c_str(), "w");
    if (!f) { perror("save cursor"); return; }
    fprintf(f, "%" PRIu64 "\n", c);
    ::fclose(f);
}

// Parse "MEMBER <namelen> <size> <crc>".
bool parse_member(const std::string& line, uint32_t& namelen,
                  uint64_t& size, uint32_t& crc) {
    return sscanf(line.c_str(), "MEMBER %u %" SCNu64 " %x",
                  &namelen, &size, &crc) == 3;
}

int run_reader(const std::string& sock, const std::string& cursor_path,
               const std::string& receipt_path, const std::string& outdir,
               bool verify_only, uint64_t pause_after, uint64_t pause_seconds,
               const std::string& expected_total) {
    arc::LineSock s;
    if (!s.connect(sock)) return 1;

    uint64_t cursor = load_cursor(cursor_path);
    {
        char h[128];
        snprintf(h, sizeof(h), "HELLO READER %" PRIu64, cursor);
        if (!s.send_line(h) || !s.expect("OK")) return 1;
    }
    FILE* receipt = ::fopen(receipt_path.c_str(), "a");
    if (!receipt) { perror("open receipt"); return 1; }

    uint64_t consumed = 0;
    while (true) {
        if (!s.send_line("NEXT")) return 1;
        std::string line;
        if (!s.recv_line(line)) { fprintf(stderr, "connection closed early\n"); return 1; }

        if (line == "END") break;

        if (line.rfind("ERROR ", 0) == 0) {
            int kind; uint32_t vol; uint64_t vol_off, global_off;
            if (sscanf(line.c_str(), "ERROR %d %u %" SCNu64 " %" SCNu64,
                       &kind, &vol, &vol_off, &global_off) != 4) {
                fprintf(stderr, "bad ERROR frame: %s\n", line.c_str()); return 1;
            }
            fprintf(receipt, "%s\n",
                    arc::receipt_error(cursor, kind, vol, vol_off, global_off).c_str());
            fflush(receipt);
            ++cursor; ++consumed;
        } else if (line.rfind("MEMBER ", 0) == 0) {
            uint32_t namelen, crc; uint64_t size;
            if (!parse_member(line, namelen, size, crc)) {
                fprintf(stderr, "bad MEMBER frame: %s\n", line.c_str()); return 1;
            }
            std::string name(namelen, '\0');
            if (namelen && !s.recv_exact(&name[0], namelen)) return 1;
            std::string nl;
            if (!s.recv_line(nl) || !nl.empty()) { fprintf(stderr, "name framing error\n"); return 1; }

            arc::Crc32 crc_calc;
            int out_fd = -1;
            if (!verify_only) {
                std::string base = name;
                for (char& ch : base) if (ch == '/' || ch == '\\') ch = '_';
                char fn[512];
                snprintf(fn, sizeof(fn), "%s/%08llu-%s",
                         outdir.c_str(), (unsigned long long)cursor, base.c_str());
                out_fd = ::open(fn, O_WRONLY | O_CREAT | O_TRUNC, 0644);
                if (out_fd < 0) { perror("open member output"); return 1; }
            }
            bool ok = s.recv_stream(size, [&](const char* p, size_t n) {
                crc_calc.update(reinterpret_cast<const unsigned char*>(p), n);
                if (out_fd >= 0) {
                    const char* q = p; size_t left = n;
                    while (left) {
                        ssize_t w = ::write(out_fd, q, left);
                        if (w <= 0) { perror("member write"); exit(1); }
                        q += w; left -= (size_t)w;
                    }
                }
            });
            if (!ok) { fprintf(stderr, "member body truncated on wire\n"); return 1; }
            if (out_fd >= 0) ::close(out_fd);
            if (crc_calc.value() != crc) {
                fprintf(stderr, "reader-side CRC mismatch for seq %" PRIu64 "\n", cursor);
                return 1;
            }
            fprintf(receipt, "%s\n",
                    arc::receipt_member(cursor, name, size, crc).c_str());
            fflush(receipt);
            ++cursor; ++consumed;
        } else {
            fprintf(stderr, "unexpected frame: %s\n", line.c_str());
            return 1;
        }

        save_cursor(cursor_path, cursor);
        if (pause_after && consumed == pause_after) {
            fprintf(stderr, "[read] pause after %" PRIu64
                    " entries (cursor=%" PRIu64 "), sleeping %" PRIu64 "s\n",
                    consumed, cursor, pause_seconds);
            ::fflush(receipt);
            ::fclose(receipt);
            s.close();
            ::sleep((unsigned)pause_seconds);
            // Reconnect and resume from the persisted cursor.
            if (!s.connect(sock)) return 1;
            char h[128];
            snprintf(h, sizeof(h), "HELLO READER %" PRIu64, cursor);
            if (!s.send_line(h) || !s.expect("OK")) return 1;
            receipt = ::fopen(receipt_path.c_str(), "a");
            if (!receipt) { perror("reopen receipt"); return 1; }
        }
    }

    ::fclose(receipt);
    save_cursor(cursor_path, cursor);
    if (!s.send_line("BYE")) return 1;
    std::string ok; s.recv_line(ok);
    s.close();
    fprintf(stderr, "[read] done at cursor %" PRIu64 "\n", cursor);
    if (!expected_total.empty()) {
        // Optional sanity check against manifest entry count.
        FILE* m = ::fopen(expected_total.c_str(), "r");
        if (m) {
            uint64_t lines = 0; std::string tmp;
            char buf[1024];
            while (fgets(buf, sizeof(buf), m)) ++lines;
            ::fclose(m);
            if (lines != cursor) {
                fprintf(stderr, "[read] entry count %" PRIu64
                        " != manifest %" PRIu64 "\n", cursor, lines);
                return 1;
            }
        }
    }
    return 0;
}

} // namespace

int read_main(int argc, char** argv) {
    if (argc < 6) {
        fprintf(stderr,
            "usage: arc read <socket> <cursor-file> <receipt-file> "
            "<verify|recover[:dir]> [pause-after:N:sleep-sec] [manifest]\n");
        return 2;
    }
    std::string mode = argv[5];
    bool verify_only = (mode.rfind("verify", 0) == 0);
    std::string outdir = ".";
    if (!verify_only) {
        auto colon = mode.find(':');
        if (colon != std::string::npos) outdir = mode.substr(colon + 1);
        else outdir = "recovered";
        ::mkdir(outdir.c_str(), 0755);
    }
    uint64_t pause_after = 0, pause_sec = 0;
    if (argc >= 7) {
        if (sscanf(argv[6], "pause-after:%" SCNu64 ":%" SCNu64,
                   &pause_after, &pause_sec) != 2) {
            fprintf(stderr, "bad pause spec\n"); return 2;
        }
    }
    return run_reader(argv[2], argv[3], argv[4], outdir, verify_only,
                      pause_after, pause_sec, argc >= 8 ? argv[7] : "");
}
