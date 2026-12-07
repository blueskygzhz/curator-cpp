// Port of upstream cosmos_xenna/utils/approx.py (cosmos-xenna v0.2.0).

#include "curator/third_party/cosmos_xenna/utils/approx.h"

#include <cmath>

namespace curator {
namespace cosmos_xenna {
namespace utils {

bool float_eq(double a, double b, double epsilon) {
    return std::fabs(a - b) < epsilon;
}

bool float_gt(double a, double b, double epsilon) {
    return (a - b) > epsilon;
}

bool float_lt(double a, double b, double epsilon) {
    return (b - a) > epsilon;
}

bool float_gte(double a, double b, double epsilon) {
    return !float_lt(a, b, epsilon);
}

bool float_lte(double a, double b, double epsilon) {
    return !float_gt(a, b, epsilon);
}

bool is_almost_whole(double x, double epsilon) {
    return std::fabs(x - std::round(x)) < epsilon;
}

}  // namespace utils
}  // namespace cosmos_xenna
}  // namespace curator
