#ifndef CURATOR_THIRD_PARTY_COSMOS_XENNA_UTILS_APPROX_H
#define CURATOR_THIRD_PARTY_COSMOS_XENNA_UTILS_APPROX_H

namespace curator {
namespace cosmos_xenna {
namespace utils {

// Port of upstream cosmos_xenna/utils/approx.py (cosmos-xenna v0.2.0).
constexpr double kApproxEpsilon = 1e-6;

// abs(a - b) < epsilon
bool float_eq(double a, double b, double epsilon = kApproxEpsilon);
// (a - b) > epsilon
bool float_gt(double a, double b, double epsilon = kApproxEpsilon);
// (b - a) > epsilon
bool float_lt(double a, double b, double epsilon = kApproxEpsilon);
// not float_lt(a, b, epsilon)
bool float_gte(double a, double b, double epsilon = kApproxEpsilon);
// not float_gt(a, b, epsilon)
bool float_lte(double a, double b, double epsilon = kApproxEpsilon);
// abs(x - round(x)) < epsilon
bool is_almost_whole(double x, double epsilon = kApproxEpsilon);

}  // namespace utils
}  // namespace cosmos_xenna
}  // namespace curator

#endif
