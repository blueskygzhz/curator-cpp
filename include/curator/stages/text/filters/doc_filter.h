#ifndef CURATOR_STAGES_TEXT_FILTERS_DOC_FILTER_H
#define CURATOR_STAGES_TEXT_FILTERS_DOC_FILTER_H

#include <string>

#include "curator/stages/text/filters/score_filter.h"

namespace curator {

// Port of upstream filters/doc_filter.py DocumentFilter.
class DocumentFilter {
public:
    virtual ~DocumentFilter() = default;
    virtual const char* name() const = 0;
    virtual Score score_document(const std::string& text) const = 0;
    virtual bool keep_document(const Score& score) const = 0;
};

}  // namespace curator

#endif
