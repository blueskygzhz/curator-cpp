#ifndef CURATOR_MD5_H
#define CURATOR_MD5_H

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>

namespace curator {
namespace detail {

using Md5Digest = std::array<std::uint32_t, 4>;

// RFC 1321 digest used for compatibility with the upstream cuDF grouping key.
inline Md5Digest md5(const std::string& bytes) {
    static const std::uint32_t constants[64] = {
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
        0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,
        0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
        0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,
        0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
        0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
        0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
    };
    static const unsigned shifts[4][4] = {{7, 12, 17, 22}, {5, 9, 14, 20}, {4, 11, 16, 23}, {6, 10, 15, 21}};
    Md5Digest state = {{0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476}};
    const auto compress = [&](const unsigned char* block) {
        std::uint32_t words[16];
        for (unsigned i = 0; i < 16; ++i) {
            words[i] = 0;
            for (unsigned j = 0; j < 4; ++j) {
                words[i] |= static_cast<std::uint32_t>(block[i * 4 + j]) << (j * 8);
            }
        }
        auto a = state[0], b = state[1], c = state[2], d = state[3];
        for (unsigned i = 0; i < 64; ++i) {
            const auto round = i / 16;
            std::uint32_t f;
            unsigned g;
            switch (round) {
                case 0: f = (b & c) | (~b & d); g = i; break;
                case 1: f = (d & b) | (~d & c); g = (5 * i + 1) % 16; break;
                case 2: f = b ^ c ^ d; g = (3 * i + 5) % 16; break;
                default: f = c ^ (b | ~d); g = (7 * i) % 16; break;
            }
            const auto value = a + f + constants[i] + words[g];
            const auto shift = shifts[round][i % 4];
            a = d;
            d = c;
            c = b;
            b += (value << shift) | (value >> (32 - shift));
        }
        state[0] += a;
        state[1] += b;
        state[2] += c;
        state[3] += d;
    };

    const auto* data = reinterpret_cast<const unsigned char*>(bytes.data());
    const auto full = bytes.size() - bytes.size() % 64;
    for (std::size_t i = 0; i < full; i += 64) {
        compress(data + i);
    }
    unsigned char tail[128] = {};
    const auto remaining = bytes.size() - full;
    for (std::size_t i = 0; i < remaining; ++i) {
        tail[i] = data[full + i];
    }
    tail[remaining] = 0x80;
    const unsigned end = remaining < 56 ? 64 : 128;
    const auto bit_length = static_cast<std::uint64_t>(bytes.size()) * 8;
    for (unsigned i = 0; i < 8; ++i) {
        tail[end - 8 + i] = static_cast<unsigned char>(bit_length >> (8 * i));
    }
    compress(tail);
    if (end == 128) {
        compress(tail + 64);
    }
    return state;
}

}  // namespace detail
}  // namespace curator

#endif
