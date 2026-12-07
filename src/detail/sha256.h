#ifndef CURATOR_DETAIL_SHA256_H
#define CURATOR_DETAIL_SHA256_H

#include <string>

namespace curator {
namespace detail {

std::string sha256_hex(const std::string& text);

}  // namespace detail
}  // namespace curator

#endif
