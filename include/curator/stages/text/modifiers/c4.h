#ifndef CURATOR_STAGES_TEXT_MODIFIERS_C4_H
#define CURATOR_STAGES_TEXT_MODIFIERS_C4_H

#include "curator/stages/text/modifiers/doc_modifier.h"

namespace curator {

// Port of upstream BoilerPlateStringModifier (modifiers/string/c4.py).
class BoilerPlateStringModifier : public DocumentModifier {
public:
    explicit BoilerPlateStringModifier(bool remove_if_at_top_or_bottom = true);
    const char* name() const override { return "BoilerPlateStringModifier"; }
    std::string modify_document(const std::string& text) const override;

private:
    bool remove_if_at_top_or_bottom_;
};

}  // namespace curator

#endif
