// Adapter for the reference ORAM (self-test only).
#pragma once
#include "RingORAM.h"
#include <memory>
inline std::unique_ptr<RingORAM> makeOram(uint32_t record_bytes) {
    return std::unique_ptr<RingORAM>(new RingORAM(/*height=*/10, /*Z=*/4, record_bytes, /*seed=*/7));
}
// Bucket I/O is already instrumented inside ref/RingORAM.h.
inline void openStorageTrace(const char* path) { TraceLog::get().open(path); }
