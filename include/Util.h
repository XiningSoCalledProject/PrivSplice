/*
*  Copyright 2016 by SEAL-ORAM Project
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

//
// Created by Dong Xie on 7/6/2016.
//
// 10/21/26 (DeFlex / DePart security fix) — same API, same ciphertext format
// (IV(16) || AES-CFB(plain), so |cipher| = 16 + |plain|), but:
//   1. rand_int / psuedo_random_permute draw from a CRYPTOGRAPHIC generator
//      (Crypto++ AutoSeededRandomPool).  They used std::mt19937, whose state
//      can in principle be reconstructed from enough outputs.  RingORAM uses
//      rand_int for the real/dummy slot layout of every bucket (WriteBucket)
//      and for the dummy slot read in each bucket (GetBlockOffset); the slot
//      read is visible to the storage server, so the outputs were partially
//      observable and the secret slot permutation could become predictable.
//   2. Thread-safe: every random generator and the AES handlers are
//      thread_local (each thread seeds its own pool from the OS).  The old
//      process-wide CFB handlers were shared mutable state.
//   3. No variable-length arrays on the stack (large values could overflow
//      the stack; VLAs are also not standard C++).
// The members rd, gen, encrypt_handler, decrypt_handler are kept (now
// thread_local) only for source compatibility; Util itself no longer uses
// gen for anything security-relevant.
//
#ifndef SEAL_ORAM_UTIL_H
#define SEAL_ORAM_UTIL_H

#include <cstddef>
#include <cstdint>
#include <string>
#include <random>
#include <cryptopp/osrng.h>
#include <cryptopp/modes.h>
#include <cryptopp/aes.h>

using namespace CryptoPP;

class Util {
public:
    static void aes_encrypt(const std::string& plain, const byte* key, std::string& cipher);
    static void aes_decrypt(const std::string& cipher, const byte* key, std::string& plain);
    static std::string sha256_hash(const std::string& key, const std::string& salt);
    static std::string generate_random_block(const size_t& length);

    // Uniform in [0, n) from the CSPRNG (unbiased).  n must be >= 1.
    static size_t rand_int(size_t n);

    // Fisher-Yates with CSPRNG indices (name kept for compatibility).
    template<typename T>
    static void psuedo_random_permute(T* items, size_t n) {
        if (n < 2) return;
        for (size_t i = n - 1; i > 0; --i) {
            size_t j = rand_int(i + 1);
            T tmp = items[i];
            items[i] = items[j];
            items[j] = tmp;
        }
    }

    static size_t key_length;
    static size_t aes_block_size;
    static thread_local AutoSeededRandomPool prng;          // CSPRNG, one per thread
    static thread_local CFB_Mode<AES>::Encryption encrypt_handler;
    static thread_local CFB_Mode<AES>::Decryption decrypt_handler;

    // Compatibility only (not used by Util any more; do not use for anything
    // an adversary can observe).
    static thread_local std::random_device rd;
    static thread_local std::mt19937 gen;
};

#endif //SEAL_ORAM_UTIL_H
