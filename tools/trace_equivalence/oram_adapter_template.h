// oram_adapter.h for the PRODUCTION RingORAM - copy into its own directory,
// fill in the three ADAPT points, build driver.cpp with -I<that directory>.
#pragma once
#include "RingORAM.h"        // ADAPT 1: your RingORAM header (seal-oram-netio)
#include "trace_log.h"
#include <memory>

inline std::unique_ptr<RingORAM> makeOram(uint32_t record_bytes) {
    // ADAPT 2: construct EXACTLY as the server proxy does (height, Z, S, A,
    // storage backend, block size = record_bytes).  Example:
    //   return std::unique_ptr<RingORAM>(new RingORAM(height, Z, S, A, record_bytes, ...));
    (void)record_bytes;
    static_assert(sizeof(RingORAM) == 0, "fill in makeOram() in oram_adapter.h");
    return nullptr;
}

inline void openStorageTrace(const char* path) {
    TraceLog::get().open(path);
    // ADAPT 3: in the RingORAM storage layer add, at every bucket transfer,
    //   TraceLog::get().rec('R', bytes, bucket_id);   // after reading a bucket / slot
    //   TraceLog::get().rec('W', bytes, bucket_id);   // after writing a bucket
    // Record LOGICAL bucket I/O (one row per bucket or per slot read), not
    // TCP chunks: bucket-level equivalence can only be judged from these rows.
}
