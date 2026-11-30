// RingORAM.h - RECONSTRUCTED for the test harness from the definitions and
// member uses in seal-oram-netio's RingORAM.cpp (the uploaded RingORAM.h was
// the DeFlex test stub, not the production header).  Replace with the real
// header for the production build.  pos_map_contains / get_pos_map_size are
// what the DeFlex server proxy calls; they are implemented here on
// block_chunks_pos.
#pragma once
#include "Util.h"
#include "NetIOConnector.h"
#include <cryptopp/osrng.h>
#include <cstdint>
#include <map>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

using CryptoPP::byte;

enum class OpType : uint8_t { READ = 0, UPDATE = 1, INSERT = 2, DELETE = 3 };

struct pair_hash {
    size_t operator()(const std::pair<uint32_t, uint32_t>& p) const {
        return std::hash<uint64_t>()((uint64_t(p.first) << 32) | p.second);
    }
};
struct BucketBlock {
    std::vector<bool> valids;
    std::vector<uint32_t> ptrs;
    std::vector<std::pair<uint32_t, uint32_t>> addrs;
    uint32_t count = 0;
};
struct RingBucket {
    explicit RingBucket(uint32_t n) : block(n) {}
    std::vector<std::string> block;
};
struct SlotPayload { uint32_t global_slot_id = 0; std::string cipher; };

class RingORAM {
public:
    RingORAM(const uint32_t& n, const uint32_t& buck_size, const std::string& pathoram_name,
             const uint32_t& block_length, NetIOConnector* ORAMO, const uint32_t& S_input,
             const uint32_t permanent_stash_reserve = 0);
    ~RingORAM();
    std::string get(const uint32_t& key);
    std::string access(uint32_t block_id, OpType op, const std::string& data_in);
    void flush_stash_if_needed();
    void bulk_load_stash(const std::vector<std::pair<uint32_t, std::string>>& records);
    std::vector<SlotPayload> generate_dummy_tree_payload();
    uint32_t get_total_slot_count() const;
    SlotPayload generate_one_dummy_slot(uint32_t slot_index);

    bool pos_map_contains(uint32_t k) const {
        auto it = block_chunks_pos.find(k);
        return it != block_chunks_pos.end() && !it->second.empty();
    }
    uint32_t get_pos_map_size() const {
        uint32_t n = 0;
        for (const auto& kv : block_chunks_pos) n += !kv.second.empty();
        return n;
    }
    size_t stash_size() const { return stash.size(); }

private:
    void stash_insert(uint32_t block_id, uint32_t chunk_id, const std::string& data);
    std::pair<uint32_t, bool> GetBlockOffset(uint32_t bucket_idx, std::pair<uint32_t, uint32_t> block_chunk_id);
    std::string ReadPath(uint32_t PathID, std::pair<uint32_t, uint32_t> block_chunk_id);
    void ReadBucket(uint32_t bucket_idx);
    void EarlyReshuffle(uint32_t Path_ID);
    void WriteBucket(uint32_t bucket_idx);
    uint32_t reverse_bits(uint32_t val, uint32_t bitlen);
    void EvictPath();

    uint32_t round = 0, bucket_size = 0, S = 0, permanent_stash_reserve_ = 0, blocks_Z = 0;
    std::string name;
    uint32_t n_blocks = 0, height = 0, num_leaves = 0, A = 0, stash_limit = 0, stash_high_watermark = 0;
    uint32_t G = 0;
    byte* ecrypt_key = nullptr;
    NetIOConnector* conn = nullptr;
    uint32_t block_size = 0;
    std::unordered_map<uint32_t, std::map<uint32_t, uint32_t>> block_chunks_pos;
    std::vector<RingBucket> buckets;
    std::unordered_map<uint32_t, BucketBlock> bucket_blockdata;
    std::unordered_map<std::pair<uint32_t, uint32_t>, std::string, pair_hash> stash;
};
