#ifndef CURATOR_UTILS_HASH_UTILS_H
#define CURATOR_UTILS_HASH_UTILS_H

#include <string>
#include <vector>

namespace curator {

// "|".join(sorted(inputs)) + "|" + seed, SHA-256 hex digest truncated to 12 characters.
std::string get_deterministic_hash(std::vector<std::string> inputs, const std::string& seed = "");

}  // namespace curator

#endif
