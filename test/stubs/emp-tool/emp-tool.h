// Test stub: networking is bypassed in the tests.
#pragma once
#include <cstddef>
#include <stdexcept>
namespace emp {
class NetIO {
public:
    NetIO(const char*, int) { throw std::runtime_error("NetIO stub: no network in tests"); }
    void send_data(const void*, size_t) {}
    void recv_data(void*, size_t) {}
    void flush() {}
};
}
