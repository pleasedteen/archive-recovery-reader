// Single-binary entry point; dispatches to subcommands.
#include <cstdio>
#include <cstring>
#include <string>

int server_main(int argc, char** argv);
int ingest_main(int argc, char** argv);
int read_main(int argc, char** argv);
int gen_main(int argc, char** argv);

static int usage() {
    fprintf(stderr,
        "arc - local bounded-memory archive reading service\n\n"
        "usage:\n"
        "  arc serve  <socket> <datadir>\n"
        "  arc gen    <outdir> <target-mib>\n"
        "  arc ingest <socket> <datadir> <chunk-bytes> [volume-files...]\n"
        "  arc read   <socket> <cursor-file> <receipt-file>\n"
        "             <verify|recover[:dir]> [pause-after:N:sleep-sec]\n"
        "             [manifest]\n");
    return 2;
}

int main(int argc, char** argv) {
    if (argc < 2) return usage();
    std::string cmd = argv[1];
    if (cmd == "serve")  return server_main(argc, argv);
    if (cmd == "gen")    return gen_main(argc, argv);
    if (cmd == "ingest") return ingest_main(argc, argv);
    if (cmd == "read")   return read_main(argc, argv);
    return usage();
}
