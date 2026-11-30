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
// 10/21/26: CSPRNG rand_int, thread_local state, no VLAs (see Util.h).
//

#include "Util.h"

#include <cryptopp/sha.h>
#include <stdexcept>

using namespace CryptoPP;

size_t Util::key_length = (size_t)AES::DEFAULT_KEYLENGTH;
size_t Util::aes_block_size = (size_t)AES::BLOCKSIZE;
thread_local AutoSeededRandomPool Util::prng;
thread_local CFB_Mode<AES>::Encryption Util::encrypt_handler;
thread_local CFB_Mode<AES>::Decryption Util::decrypt_handler;
thread_local std::random_device Util::rd;
thread_local std::mt19937 Util::gen(Util::rd());

size_t Util::rand_int(size_t n) {
    if (n == 0) throw std::invalid_argument("Util::rand_int: n must be >= 1");
    if (n == 1) return 0;
    if (n - 1 <= 0xFFFFFFFFull) {
        // Crypto++ GenerateWord32 is uniform on [min, max] (rejection sampling).
        return static_cast<size_t>(prng.GenerateWord32(0, static_cast<word32>(n - 1)));
    }
    // n > 2^32: rejection sampling on 64-bit words.
    const uint64_t limit = UINT64_MAX - (UINT64_MAX % static_cast<uint64_t>(n));
    uint64_t x;
    do {
        prng.GenerateBlock(reinterpret_cast<byte*>(&x), sizeof x);
    } while (x >= limit);
    return static_cast<size_t>(x % static_cast<uint64_t>(n));
}

void Util::aes_encrypt(const std::string& plain, const byte* key, std::string& cipher) {
    byte iv[AES::BLOCKSIZE];
    prng.GenerateBlock(iv, sizeof iv);
    encrypt_handler.SetKeyWithIV(key, key_length, iv, aes_block_size);
    cipher.resize(aes_block_size + plain.size());
    std::copy(iv, iv + aes_block_size, reinterpret_cast<byte*>(&cipher[0]));
    if (!plain.empty())
        encrypt_handler.ProcessData(reinterpret_cast<byte*>(&cipher[aes_block_size]),
                                    reinterpret_cast<const byte*>(plain.data()), plain.size());
}

void Util::aes_decrypt(const std::string& cipher, const byte* key, std::string& plain) {
    if (cipher.size() < aes_block_size) {
        throw std::invalid_argument("Util::aes_decrypt: ciphertext shorter than the IV");
    }
    decrypt_handler.SetKeyWithIV(key, key_length, reinterpret_cast<const byte*>(cipher.data()), aes_block_size);
    const size_t n = cipher.size() - aes_block_size;
    plain.resize(n);
    if (n)
        decrypt_handler.ProcessData(reinterpret_cast<byte*>(&plain[0]),
                                    reinterpret_cast<const byte*>(cipher.data()) + aes_block_size, n);
}

std::string Util::sha256_hash(const std::string& key, const std::string& salt) {
    byte buf[SHA256::DIGESTSIZE];
    const std::string in = key + salt;
    SHA256().CalculateDigest(buf, reinterpret_cast<const byte*>(in.data()), in.size());
    return std::string(reinterpret_cast<const char*>(buf), (size_t)SHA256::DIGESTSIZE);
}

std::string Util::generate_random_block(const size_t& length) {
    std::string out(length, '\0');
    if (length) prng.GenerateBlock(reinterpret_cast<byte*>(&out[0]), length);
    return out;
}
