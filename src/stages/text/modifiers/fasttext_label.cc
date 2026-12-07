// Port of upstream modifiers/fasttext/fasttext_label.py FastTextLabelModifier.

#include "curator/stages/text/modifiers/fasttext_label.h"

#include <utility>

namespace curator {

FastTextLabelModifier::FastTextLabelModifier(std::string label) : label_(std::move(label)) {}

std::string FastTextLabelModifier::modify_document(const std::string& text) const {
    std::string cleaned = text;
    std::size_t pos = 0;
    while ((pos = cleaned.find("__label__", pos)) != std::string::npos) {
        cleaned.replace(pos, 9, " ");
        pos += 1;
    }
    for (char& c : cleaned) {
        if (c == '\n') {
            c = ' ';
        }
    }
    return label_ + " " + cleaned;
}

}  // namespace curator
