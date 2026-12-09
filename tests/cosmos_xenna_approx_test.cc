// Ported from cosmos-xenna v0.2.0 src/pipelines/private/scheduling/approx_utils.rs (its #[cfg(test)]
// module). The expected values are Rust's own; this file is the C++ side of the alignment check.

#include "curator/third_party/cosmos_xenna/utils/approx.h"

#include <cmath>
#include <iostream>
#include <stdexcept>
#include <string>

namespace {

using curator::cosmos_xenna::utils::float_eq;
using curator::cosmos_xenna::utils::float_gt;
using curator::cosmos_xenna::utils::float_gte;
using curator::cosmos_xenna::utils::float_lt;
using curator::cosmos_xenna::utils::float_lte;
using curator::cosmos_xenna::utils::is_almost_whole;
using curator::cosmos_xenna::utils::kApproxEpsilon;

const double E = kApproxEpsilon;

void check(bool condition, const std::string& message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void test_float_eq() {
    check(float_eq(1.0, 1.0, E), "float_eq exact");
    check(float_eq(1.0, 1.0 + E / 2.0, E), "float_eq within half epsilon");
    check(!float_eq(1.0, 1.0 + E * 2.0, E), "float_eq outside 2 epsilon");
    check(!float_eq(1.0, 1.0 - E * 2.0, E), "float_eq outside 2 epsilon below");
    check(float_eq(0.1 + 0.2, 0.3, E), "float_eq absorbs 0.1+0.2");
}

void test_float_gt() {
    check(float_gt(1.0, 0.0, E), "float_gt basic");
    check(float_gt(1.0, 1.0 - E * 2.0, E), "float_gt beyond epsilon");
    check(!float_gt(1.0, 1.0, E), "float_gt equal is false");
    check(!float_gt(1.0, 1.0 - E / 2.0, E), "float_gt within epsilon is false");
}

void test_float_lt() {
    check(float_lt(0.0, 1.0, E), "float_lt basic");
    check(float_lt(1.0, 1.0 + E * 2.0, E), "float_lt beyond epsilon");
    check(!float_lt(1.0, 1.0, E), "float_lt equal is false");
    check(!float_lt(1.0, 1.0 + E / 2.0, E), "float_lt within epsilon is false");
}

void test_float_gte() {
    check(float_gte(1.0, 0.0, E), "float_gte basic");
    check(float_gte(1.0, 1.0, E), "float_gte equal");
    check(float_gte(1.0, 1.0 - E / 2.0, E), "float_gte within epsilon below");
    check(float_gte(1.0, 1.0 + E / 2.0, E), "float_gte within epsilon above");
    check(!float_gte(1.0, 1.0 + E * 2.0, E), "float_gte beyond epsilon");
}

void test_float_lte() {
    check(float_lte(0.0, 1.0, E), "float_lte basic");
    check(float_lte(1.0, 1.0, E), "float_lte equal");
    check(float_lte(1.0, 1.0 + E / 2.0, E), "float_lte within epsilon above");
    check(float_lte(1.0, 1.0 - E / 2.0, E), "float_lte within epsilon below");
    check(!float_lte(1.0, 1.0 - E * 2.0, E), "float_lte beyond epsilon");
}

void test_is_almost_whole() {
    check(is_almost_whole(1.0, E), "1.0 is whole");
    check(!is_almost_whole(1.001, E), "1.001 is not whole");
    check(is_almost_whole(0.9999999, E), "0.9999999 is whole");
    check(is_almost_whole(2.0, E), "2.0 is whole");
    check(is_almost_whole(1.99999999, E), "1.99999999 is whole");
    check(is_almost_whole(1.0 + E / 2.0, E), "1 + half epsilon is whole");
    check(!is_almost_whole(1.0 + E * 2.0, E), "1 + 2 epsilon is not whole");
}

}  // namespace

int main() {
    try {
        test_float_eq();
        test_float_gt();
        test_float_lt();
        test_float_gte();
        test_float_lte();
        test_is_almost_whole();
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}
