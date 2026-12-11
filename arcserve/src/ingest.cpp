// `arc ingest`: replays a batch of local volume files into the service.
//
// Volumes are sent in order. Each volume file is split into small DATA
// chunks, and chunk boundaries deliberately land inside members as well as
// between them, exercising the server's streaming parser.
#include "common.h"
#include "net.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <set>
#include <string>
#include <vector>

namespace {

bool send_file(arc::LineSock& s, const std::string& path, size_t chunk) {
    int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) { perror(("open " + path).c_str()); return false; }
    std::vector<char> buf(chunk);
    while (true) {
        ssize_t r = ::read(fd, buf.data(), chunk);
        if (r < 0) { perror("read volume"); ::close(fd); return false; }
        if (r == 0) break;
        char hdr[40];
        int h = snprintf(hdr, sizeof(hdr), "DATA %zd", r);
        if (!s.send_line(std::string(hdr, (size_t)h))) { ::close(fd); return false; }
        if (!s.send_all(buf.data(), (size_t)r)) { ::close(fd); return false; }
        if (!s.expect("OK")) { ::close(fd); return false; }
    }
    ::close(fd);
    return true;
}

} // namespace

int ingest_main(int argc, char** argv) {
    if (argc < 5) {
        fprintf(stderr,
                "usage: arc ingest <socket> <datadir> <chunk-bytes> "
                "[volume-files...]\n"
                "  if no volume files are given, datadir/vol-*.arc are used\n");
        return 2;
    }
    std::string sock = argv[2], dir = argv[3];
    size_t chunk = (size_t)strtoull(argv[4], nullptr, 10);
    if (chunk == 0) chunk = 64 * 1024;

    std::vector<std::string> vols;
    for (int i = 5; i < argc; ++i) vols.emplace_back(argv[i]);
    if (vols.empty()) {
        for (int i = 0; i < 10000; ++i) {
            char name[256];
            snprintf(name, sizeof(name), "%s/vol-%04u.arc", dir.c_str(), i);
            struct stat st;
            if (::stat(name, &st) != 0) break;
            vols.emplace_back(name);
        }
    }

    // Volumes whose trailing frame is an incomplete (truncated) member. The
    // generator records these in partial.txt.
    std::set<uint32_t> partial;
    {
        std::ifstream pm(dir + "/partial.txt");
        uint32_t v;
        while (pm >> v) partial.insert(v);
    }

    arc::LineSock s;
    if (!s.connect(sock)) return 1;
    if (!s.send_line("HELLO INGEST") || !s.expect("OK")) return 1;
    if (!s.send_line("BATCH") || !s.expect("OK")) return 1;

    for (uint32_t i = 0; i < vols.size(); ++i) {
        // Boundary command precedes each volume. The first volume uses BATCH;
        // later volumes use VOLUME, or VOLUME_PARTIAL when the previous volume
        // ended in an unclosed truncated member.
        if (i > 0) {
            const char* cmd = partial.count(i - 1) ? "VOLUME_PARTIAL" : "VOLUME";
            char hdr[40];
            snprintf(hdr, sizeof(hdr), "%s %u", cmd, i);
            if (!s.send_line(hdr) || !s.expect("OK")) return 1;
        }
        if (!send_file(s, vols[i], chunk)) return 1;
        fprintf(stderr, "[ingest] volume %u sent: %s%s\n", i, vols[i].c_str(),
                partial.count(i) ? " (partial)" : "");
    }

    if (!s.send_line("END_BATCH") || !s.expect("OK")) return 1;
    if (!s.send_line("BYE")) return 1;
    std::string ok;
    s.recv_line(ok);
    s.close();
    fprintf(stderr, "[ingest] batch complete, %zu volume(s)\n", vols.size());
    return 0;
}
