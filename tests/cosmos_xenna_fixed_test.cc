// Checks the C++ FixedUtil (Q16.16, cosmos-xenna FixedUtil = fixed::FixedU32<U16>) against the fixed
// crate itself. tests/fixed_point_oracle.txt is the output of the Rust oracle (fixed 1.29.0, the version
// pinned by cosmos-xenna's Cargo.lock) for the same generator, which is reproduced here line for line.
// The generator is a fixed-seed LCG, so the two sides see identical operands.

#include "curator/third_party/cosmos_xenna/utils/fixed.h"

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

using curator::cosmos_xenna::utils::FixedUtil;
using curator::cosmos_xenna::utils::to_fixed_floor_f32;

class Lcg {
public:
    explicit Lcg(std::uint64_t seed) : state_(seed) {}
    std::uint64_t next() {
        state_ = state_ * 6364136223846793005ULL + 1442695040888963407ULL;
        return state_ >> 11;
    }
    // A value in [0, 2^bits)
    std::uint32_t bits(unsigned n) {
        // 64-bit mask: a 32-bit shift by 32 is undefined behaviour in C++ (it folds differently per -O level).
        return static_cast<std::uint32_t>(next()) & static_cast<std::uint32_t>((std::uint64_t{1} << n) - 1);
    }

private:
    std::uint64_t state_;
};

std::uint32_t float_bits(float value) {
    std::uint32_t out;
    std::memcpy(&out, &value, sizeof out);
    return out;
}

// The same nine lines per iteration as tests/fixed_point_oracle.txt (see the oracle's main.rs).
std::vector<std::string> generate(std::size_t iterations) {
    Lcg rng(42);
    std::vector<std::string> lines;
    for (std::size_t i = 0; i < iterations; ++i) {
        // Same float expression, same evaluation order, in f32 as the oracle.
        const float f = static_cast<float>(rng.bits(20)) / 1024.0f - 300.0f +
                        static_cast<float>(rng.bits(3)) * 0.00390625f;
        const FixedUtil a = FixedUtil::from_num(f);
        lines.push_back("from_f32 " + std::to_string(float_bits(f)) + " bits " + std::to_string(a.to_bits()));

        const std::uint32_t bits = rng.bits(32);
        const FixedUtil b = FixedUtil::from_bits(bits);
        lines.push_back("to_f32 " + std::to_string(bits) + " " + std::to_string(float_bits(b.to_f32())));

        const std::size_t k = rng.bits(12);
        lines.push_back("from_usize " + std::to_string(k) + " " + std::to_string(FixedUtil::from_num(k).to_bits()));

        const FixedUtil x = FixedUtil::from_bits(rng.bits(24));
        const FixedUtil y = FixedUtil::from_bits(rng.bits(24) | 1u);
        const std::string xy = std::to_string(x.to_bits()) + " " + std::to_string(y.to_bits());
        lines.push_back("mul " + xy + " " + std::to_string((x * y).to_bits()));
        lines.push_back("div " + xy + " " + std::to_string((x / y).to_bits()));
        lines.push_back("add " + xy + " " + std::to_string((x + y).to_bits()));
        lines.push_back("sub " + xy + " " + std::to_string((x - y).to_bits()));
        lines.push_back("cmp " + xy + " " + std::to_string(x > y ? 1 : 0) + " " +
                        std::to_string(x <= y ? 1 : 0) + " " + std::to_string(x == y ? 1 : 0));
        lines.push_back("satsub " + xy + " " + std::to_string(x.saturating_sub(y).to_bits()));
    }
    return lines;
}

void check(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

// Rust's own semantics, spelled out: round to nearest with ties to even, truncating products, and the
// integer part of a float wrapping modulo 2^32 in release builds.
void test_rust_semantics() {
    check(FixedUtil::from_num(1.0f).to_bits() == 65536, "1.0 is 1 << 16");
    check(FixedUtil::from_num(0.5).to_bits() == 32768, "0.5 is 1 << 15");
    // 1/65536 is representable; half of it rounds to even (0), 1.5/65536 rounds to 2/65536.
    check(FixedUtil::from_num(0.5 / 65536.0).to_bits() == 0, "half an ulp ties to even (0)");
    check(FixedUtil::from_num(1.5 / 65536.0).to_bits() == 2, "1.5 ulp ties to even (2)");
    check(FixedUtil::from_num(2.5 / 65536.0).to_bits() == 2, "2.5 ulp ties to even (2)");
    check(FixedUtil::from_num(3 / 65536.0).to_bits() == 3, "3 ulp is exact");
    // Products truncate: (1.5 * 1.5) = 2.25 exactly; (1/65536 * 1/65536) truncates to 0.
    const FixedUtil onepointfive = FixedUtil::from_num(1.5);
    check((onepointfive * onepointfive).to_bits() == static_cast<std::uint32_t>(2.25 * 65536), "1.5*1.5");
    check((FixedUtil::from_bits(1) * FixedUtil::from_bits(1)).to_bits() == 0, "ulp*ulp truncates to 0");
    // Quotients truncate: 1 / 3 -> 21845 (floor of 65536/3).
    check((FixedUtil::one() / FixedUtil::from_num(3)).to_bits() == 21845, "1/3 truncates");
    // Integer from_num shifts by 16 bits.
    check(FixedUtil::from_num(static_cast<std::size_t>(7)).to_bits() == 7u << 16, "integer shift");
    // to_fixed_floor_f32 rounds down, not to nearest.
    const float x = 1.0f + 1.0f / 65536.0f * 0.75f;  // between two ulps, nearest is 1 ulp above 1.0
    check(to_fixed_floor_f32(x).to_bits() == 65536, "to_fixed_floor_f32 rounds down");
    // Division by zero is an error, as the Rust crate panics.
    bool threw = false;
    try {
        (void)(FixedUtil::one() / FixedUtil());
    } catch (const std::domain_error&) {
        threw = true;
    }
    check(threw, "division by zero must throw");
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        std::cerr << "usage: " << argv[0] << " tests/fixed_point_oracle.txt\n";
        return 2;
    }
    try {
        test_rust_semantics();

        std::ifstream oracle(argv[1]);
        if (!oracle) {
            throw std::runtime_error(std::string("cannot read ") + argv[1]);
        }
        std::vector<std::string> expected;
        for (std::string line; std::getline(oracle, line);) {
            expected.push_back(line);
        }
        // The fixture holds 300 iterations of nine lines each.
        const std::vector<std::string> actual = generate(expected.size() / 9);
        check(actual.size() == expected.size(), "line count differs from the oracle");
        for (std::size_t i = 0; i < expected.size(); ++i) {
            if (actual[i] != expected[i]) {
                throw std::runtime_error("line " + std::to_string(i + 1) + ": C++ '" + actual[i] +
                                         "' != Rust '" + expected[i] + "'");
            }
        }
        std::cout << "fixed-point port matches the fixed 1.29.0 oracle on " << expected.size() << " lines\n";
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}
