#ifndef CURATOR_STAGES_DEDUPLICATION_FUZZY_UTILS_H
#define CURATOR_STAGES_DEDUPLICATION_FUZZY_UTILS_H

namespace curator {

// Port of nemo_curator/stages/deduplication/fuzzy/utils.py: the reserved column
// names the fuzzy-dedup stages add to data frames.

inline const char* curator_default_minhash_field() { return "_minhash_signature"; }
inline const char* curator_lsh_bucket_field() { return "_bucket_id"; }
inline const char* curator_fuzzy_duplicate_group_field() { return "_duplicate_group_id"; }

}  // namespace curator

#endif  // CURATOR_STAGES_DEDUPLICATION_FUZZY_UTILS_H
