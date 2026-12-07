#ifndef CURATOR_STAGES_TEXT_MODIFIERS_DOC_MODIFIER_H
#define CURATOR_STAGES_TEXT_MODIFIERS_DOC_MODIFIER_H

#include <string>

#include "curator/tasks/document.h"

namespace curator {

// Port of upstream modifiers/doc_modifier.py DocumentModifier.
class DocumentModifier {
public:
    virtual ~DocumentModifier() = default;
    virtual const char* name() const = 0;
    virtual std::string modify_document(const std::string& text) const = 0;
    // Reads input_field and writes output_field; an empty output_field updates in place.
    DocumentBatch modify_batch(DocumentBatch batch, const std::string& input_field = "text",
                               const std::string& output_field = "") const;
};

}  // namespace curator

#endif
