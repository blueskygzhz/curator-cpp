#ifndef CURATOR_STAGES_TEXT_MODIFIERS_STRING_H
#define CURATOR_STAGES_TEXT_MODIFIERS_STRING_H

#include <string>
#include <utility>
#include <vector>

#include "curator/stages/text/modifiers/doc_modifier.h"

namespace curator {

// ---- modifiers/string/line_remover.py -------------------------------------------------------
class LineRemover : public DocumentModifier {
public:
    explicit LineRemover(std::vector<std::string> patterns);
    const char* name() const override { return "LineRemover"; }
    std::string modify_document(const std::string& text) const override;

private:
    std::vector<std::string> patterns_;
};

// ---- modifiers/string/quotation_remover.py --------------------------------------------------
class QuotationRemover : public DocumentModifier {
public:
    const char* name() const override { return "QuotationRemover"; }
    std::string modify_document(const std::string& text) const override;
};

// ---- modifiers/string/slicer.py -------------------------------------------------------------
struct SlicerBound {
    enum class Kind { None, Index, Text };
    SlicerBound() = default;
    SlicerBound(Kind bound_kind, long long bound_index, std::string bound_text)
        : kind(bound_kind), index(bound_index), text(std::move(bound_text)) {}
    Kind kind = Kind::None;
    long long index = 0;
    std::string text;
};

class Slicer : public DocumentModifier {
public:
    explicit Slicer(SlicerBound left = SlicerBound(SlicerBound::Kind::Index, 0, ""),
                    SlicerBound right = SlicerBound(), bool include_left = true, bool include_right = true,
                    bool strip = true);
    const char* name() const override { return "Slicer"; }
    std::string modify_document(const std::string& text) const override;

private:
    SlicerBound left_;
    SlicerBound right_;
    bool include_left_;
    bool include_right_;
    bool strip_;
};

// ---- modifiers/string/url_remover.py --------------------------------------------------------
class UrlRemover : public DocumentModifier {
public:
    const char* name() const override { return "UrlRemover"; }
    std::string modify_document(const std::string& text) const override;
};

// ---- modifiers/string/markdown_remover.py ---------------------------------------------------
// Supports the upstream default patterns only; custom regular expressions are rejected.
class MarkdownRemover : public DocumentModifier {
public:
    const char* name() const override { return "MarkdownRemover"; }
    std::string modify_document(const std::string& text) const override;
};

// ---- modifiers/string/newline_normalizer.py -------------------------------------------------
class NewlineNormalizer {
public:
    std::string modify_document(const std::string& text) const;
    DocumentBatch process(DocumentBatch batch, const std::string& text_field = "text") const;
};

class NewlineNormalizerModifier : public DocumentModifier {
public:
    const char* name() const override { return "NewlineNormalizer"; }
    std::string modify_document(const std::string& text) const override;

private:
    NewlineNormalizer normalizer_;
};

}  // namespace curator

#endif
