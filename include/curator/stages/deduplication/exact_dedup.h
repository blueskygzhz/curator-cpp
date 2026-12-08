#ifndef CURATOR_EXACT_DEDUP_H
#define CURATOR_EXACT_DEDUP_H

#include "curator/tasks/document.h"

namespace curator {

// Single-partition identification with existing unique signed 64-bit IDs.
// Keeps the first input row per text digest and returns only sorted removal IDs.
// When requested, normalize the hash key using cuDF 26.08 lowercase and space rules.
DocumentBatch exact_duplicate_ids(const DocumentBatch& batch, const std::string& id_field,
                                  const std::string& text_field = "text", bool normalize_text = false);

struct ExactDedupResult {
    DocumentBatch removal_ids;
    std::string id_registry_json;
};

// For local CLI parity, all paths form one ordered file group.
ExactDedupResult exact_duplicate_ids_auto(DocumentBatch batch, const std::vector<std::string>& paths,
                                          const std::string& text_field = "text", bool normalize_text = false);

// Whole-input exact deduplication over one ordered input (the ExactDuplicates barrier). Assigns
// row-order IDs, keeps the first record per text digest, and returns the surviving records in input
// order with no internal ID column. Same rules as exact_duplicate_ids + remove_duplicate_ids, which
// is how the CLI's exact-dedup / remove-duplicates pair treats one file group.
DocumentBatch exact_dedup_whole_input(DocumentBatch batch, const std::string& text_field = "text",
                                      bool normalize_text = false);

DocumentBatch assign_dedup_ids(DocumentBatch batch, const std::vector<std::string>& paths,
                               const std::string& registry_json);
DocumentBatch remove_duplicate_ids(DocumentBatch batch, const DocumentBatch& removal_ids,
                                   const std::string& id_field = "_curator_dedup_id",
                                   const std::string& duplicate_id_field = "id", bool drop_id_field = false);

}  // namespace curator

#endif
