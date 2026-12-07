#ifndef CURATOR_STAGES_TEXT_MODIFIERS_FASTTEXT_LABEL_H
#define CURATOR_STAGES_TEXT_MODIFIERS_FASTTEXT_LABEL_H

#include "curator/stages/text/modifiers/doc_modifier.h"

namespace curator {

// Port of upstream FastTextLabelModifier (modifiers/fasttext/fasttext_label.py).
class FastTextLabelModifier : public DocumentModifier {
public:
    explicit FastTextLabelModifier(std::string label);
    const char* name() const override { return "FastTextLabelModifier"; }
    std::string modify_document(const std::string& text) const override;

private:
    std::string label_;
};

}  // namespace curator

#endif
