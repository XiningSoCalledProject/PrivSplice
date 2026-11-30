// Util.h - RECONSTRUCTED for the test harness from the calls made in
// RingORAM.cpp (Util::key_length, prng, rand_int, generate_random_block,
// aes_encrypt / aes_decrypt, aes_block_size).  The production Util in
// seal-oram-netio may differ in details; only ciphertext LENGTH matters for
// the trace measurement: cipher = IV(16) || AES-CTR(plain).
#pragma once
#include <cryptopp/aes.h>
#include <cryptopp/modes.h>
#include <cryptopp/osrng.h>
#include <cstdint>
#include <string>

struct Util {
    static constexpr uint32_t key_length = CryptoPP::AES::DEFAULT_KEYLENGTH;
    static constexpr uint32_t aes_block_size = CryptoPP::AES::BLOCKSIZE;
    static CryptoPP::AutoSeededRandomPool& pool() { static CryptoPP::AutoSeededRandomPool p(false, 32); return p; }
    static inline CryptoPP::AutoSeededRandomPool& prng = pool();
    static uint32_t rand_int(uint32_t n) { return static_cast<uint32_t>(prng.GenerateWord32(0, n - 1)); }
    static std::string generate_random_block(size_t len) {
        std::string s(len, '\0');
        if (len) prng.GenerateBlock(reinterpret_cast<CryptoPP::byte*>(&s[0]), len);
        return s;
    }
    static void aes_encrypt(const std::string& plain, const CryptoPP::byte* key, std::string& cipher) {
        CryptoPP::byte iv[aes_block_size];
        prng.GenerateBlock(iv, sizeof iv);
        CryptoPP::CTR_Mode<CryptoPP::AES>::Encryption e(key, key_length, iv);
        std::string ct(plain.size(), '\0');
        if (!plain.empty()) e.ProcessData(reinterpret_cast<CryptoPP::byte*>(&ct[0]),
                                          reinterpret_cast<const CryptoPP::byte*>(plain.data()), plain.size());
        cipher.assign(reinterpret_cast<const char*>(iv), sizeof iv);
        cipher += ct;
    }
    static void aes_decrypt(const std::string& cipher, const CryptoPP::byte* key, std::string& plain) {
        if (cipher.size() < aes_block_size) { plain.clear(); return; }
        CryptoPP::CTR_Mode<CryptoPP::AES>::Decryption d(key, key_length,
            reinterpret_cast<const CryptoPP::byte*>(cipher.data()));
        plain.assign(cipher.size() - aes_block_size, '\0');
        if (!plain.empty()) d.ProcessData(reinterpret_cast<CryptoPP::byte*>(&plain[0]),
                                          reinterpret_cast<const CryptoPP::byte*>(cipher.data()) + aes_block_size, plain.size());
    }
};
