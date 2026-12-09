#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_UTILS_FIXED_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_UTILS_FIXED_H

// Port of the FixedUtil type of cosmos-xenna v0.2.0 (scheduling/resources.rs): fixed::FixedU32<U16>,
// an unsigned 32-bit value with 16 fractional bits (Q16.16), as pinned by Cargo.lock (fixed 1.29.0).
//
// The semantics follow the fixed crate, verified against it by tests/fixed_point_oracle.txt:
//   * from_num(float): rounds to the nearest value, ties to even; the integer part wraps modulo 2^32
//     (release-build behaviour of the Rust crate, which the scheduler runs with).
//   * from_num(integer): the integer shifted left 16 bits, wrapping modulo 2^32.
//   * to_num<float>: rounds to the nearest float, ties to even.
//   * a * b: (a*b) >> 16 computed on 64 bits, truncated (rounds toward zero).
//   * a / b: (a << 16) / b truncated; dividing by zero panics in Rust, so it throws here.
//   * a + b, a - b: wrapping 32-bit addition and subtraction on the bit patterns.
// Comparisons compare the bit patterns.

#include <cmath>
#include <cstdint>
#include <stdexcept>
#include <type_traits>

namespace curator {
namespace cosmos_xenna {
namespace utils {

class FixedUtil {
public:
    static constexpr int kFracBits = 16;

    constexpr FixedUtil() : bits_(0) {}

    static constexpr FixedUtil from_bits(std::uint32_t bits) { return FixedUtil(bits, Raw{}); }
    constexpr std::uint32_t to_bits() const { return bits_; }

    // fixed::FixedU32::from_num for floats: nearest, ties to even; the integer value wraps.
    static FixedUtil from_num(double value) {
        const double scaled = std::nearbyint(value * 65536.0);  // exact: scaling by 2^16 is exact
        // Beyond the int64 range the Rust crate wraps in a way this port does not reproduce; refuse
        // rather than convert undefined behaviour. Scheduler inputs are far inside this range.
        if (!(scaled > -9.2e18 && scaled < 9.2e18)) {
            throw std::overflow_error("FixedUtil::from_num: value outside the supported range");
        }
        const auto integer = static_cast<std::int64_t>(scaled);
        return FixedUtil(static_cast<std::uint32_t>(integer), Raw{});
    }
    static FixedUtil from_num(float value) { return from_num(static_cast<double>(value)); }

    // fixed::FixedU32::from_num for integers (usize and friends): the value shifted left 16 bits.
    template <typename Integer,
              typename = typename std::enable_if<std::is_integral<Integer>::value>::type>
    static FixedUtil from_num(Integer value) {
        const auto shifted = static_cast<std::uint64_t>(value) << kFracBits;
        return FixedUtil(static_cast<std::uint32_t>(shifted), Raw{});
    }

    // fixed::FixedU32::to_num::<f32>: the bit pattern divided by 2^16. Converting the 32-bit integer to
    // float rounds once (nearest, ties to even); dividing by a power of two is exact.
    float to_f32() const {
        return static_cast<float>(bits_) / 65536.0f;
    }

    FixedUtil operator+(FixedUtil rhs) const { return FixedUtil(bits_ + rhs.bits_, Raw{}); }
    FixedUtil operator-(FixedUtil rhs) const { return FixedUtil(bits_ - rhs.bits_, Raw{}); }

    FixedUtil operator*(FixedUtil rhs) const {
        const std::uint64_t product = static_cast<std::uint64_t>(bits_) *
                                      (static_cast<std::uint64_t>(rhs.bits_) << kFracBits);
        return FixedUtil(static_cast<std::uint32_t>(product >> 32), Raw{});
    }

    FixedUtil operator/(FixedUtil rhs) const {
        if (rhs.bits_ == 0) {
            throw std::domain_error("FixedUtil division by zero");
        }
        const std::uint64_t quotient =
            (static_cast<std::uint64_t>(bits_) << kFracBits) / rhs.bits_;
        return FixedUtil(static_cast<std::uint32_t>(quotient), Raw{});
    }

    // Saturating subtraction on the bit pattern, as u32::saturating_sub.
    FixedUtil saturating_sub(FixedUtil rhs) const {
        return FixedUtil(bits_ > rhs.bits_ ? bits_ - rhs.bits_ : 0, Raw{});
    }

    bool operator==(FixedUtil rhs) const { return bits_ == rhs.bits_; }
    bool operator!=(FixedUtil rhs) const { return bits_ != rhs.bits_; }
    bool operator<(FixedUtil rhs) const { return bits_ < rhs.bits_; }
    bool operator<=(FixedUtil rhs) const { return bits_ <= rhs.bits_; }
    bool operator>(FixedUtil rhs) const { return bits_ > rhs.bits_; }
    bool operator>=(FixedUtil rhs) const { return bits_ >= rhs.bits_; }

    // FixedUtil::ZERO and FixedUtil::ONE.
    static constexpr FixedUtil zero() { return FixedUtil(); }
    static constexpr FixedUtil one() { return FixedUtil(std::uint32_t{1} << kFracBits, Raw{}); }

private:
    struct Raw {};
    constexpr FixedUtil(std::uint32_t bits, Raw) : bits_(bits) {}

    std::uint32_t bits_;
};

// Round down to the nearest fixed-point value (scheduling/resources.rs to_fixed_floor_f32).
inline FixedUtil to_fixed_floor_f32(float x) {
    const FixedUtil f = FixedUtil::from_num(x);
    if (f.to_f32() > x) {
        return FixedUtil::from_bits(f.to_bits() > 0 ? f.to_bits() - 1 : 0);
    }
    return f;
}

}  // namespace utils
}  // namespace cosmos_xenna
}  // namespace curator

#endif
