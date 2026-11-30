// trace_log.h - minimal storage-trace recorder for the (M5) measurement.
//
// Two ways to capture the server-proxy <-> storage traffic of RingORAM:
//   (a) storage behind a TCP connection  -> run relay.py between them;
//   (b) storage in-process / local files -> call TraceLog::rec() from the
//       storage backend's bucket read / write functions (ADAPT in your
//       RingORAM: one line in each of e.g. read_bucket(), write_bucket()).
// Both produce CSV rows:  t_ns,dir,bytes,bucket   (bucket = -1 if unknown)
#pragma once
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <mutex>

struct TraceLog {
    static TraceLog& get() { static TraceLog t; return t; }
    void open(const char* path) { f_ = std::fopen(path, "w"); std::fprintf(f_, "t_ns,dir,bytes,bucket\n"); }
    void rec(char dir, uint64_t bytes, int64_t bucket = -1) {
        if (!f_) return;
        std::lock_guard<std::mutex> lk(mu_);
        std::fprintf(f_, "%lld,%c,%llu,%lld\n", (long long)now(), dir,
                     (unsigned long long)bytes, (long long)bucket);
    }
    static int64_t now() {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(
                   std::chrono::steady_clock::now().time_since_epoch()).count();
    }
    ~TraceLog() { if (f_) std::fclose(f_); }
private:
    std::FILE* f_ = nullptr;
    std::mutex mu_;
};
