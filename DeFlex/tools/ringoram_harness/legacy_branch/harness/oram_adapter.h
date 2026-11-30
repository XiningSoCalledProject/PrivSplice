// oram_adapter.h - driver adapter for seal-oram-netio's RingORAM (harness).
// Parameters mirror RingORAM_helper.cpp: bucket size 8, S = 4,
// block_size = record_bytes + AES block + 2*4.
#pragma once
#include "RingORAM.h"
#include <cstdlib>
#include <memory>

inline NetIOConnector* g_conn = nullptr;
inline std::unique_ptr<RingORAM> makeOram(uint32_t record_bytes) {
    const uint32_t Zb = 8, S = 4;
    const uint32_t n = std::getenv("ORAM_N") ? std::atoi(std::getenv("ORAM_N")) : 2048;
    g_conn = new NetIOConnector();
    g_conn->bucket_size = Zb;
    const uint32_t block_size = record_bytes + Util::aes_block_size + 2 * sizeof(uint32_t);
    return std::unique_ptr<RingORAM>(new RingORAM(n, Zb, "RingORAM", block_size, g_conn, S));
}
inline void openStorageTrace(const char* path) { TraceLog::get().open(path); }
