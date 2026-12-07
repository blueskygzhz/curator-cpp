#include "curator/tasks/ocr.h"

#include <algorithm>
#include <stdexcept>

#include "curator/stages/detail/fragments.h"

namespace curator {
namespace {

// Python truthiness of a raw JSON fragment (str(value or "") semantics).
bool fragment_falsy(const std::string& f) {
    if (f == "null" || f == "false") {
        return true;
    }
    if (detail::fragment_is_number(f)) {
        return detail::fragment_to_double(f) == 0.0;
    }
    if (detail::fragment_is_string(f)) {
        return decode_json_string(f).empty();
    }
    if (detail::fragment_is_array(f)) {
        return f == "[]";
    }
    if (detail::fragment_is_object(f)) {
        return f == "{}";
    }
    return false;
}

long long int_fragment(const std::string& f, const char* what) {
    if (!detail::fragment_is_int(f)) {
        throw std::invalid_argument(std::string("expected integer ") + what + ", got " + f);
    }
    return detail::fragment_to_int(f);
}

}  // namespace

OCRDenseItem OCRDenseItem::from_dict(const JsonMap& data) {
    OCRDenseItem item;
    const auto bbox = data.find("bbox_2d");
    if (bbox != data.end() && !detail::fragment_is_null(bbox->second)) {
        if (detail::fragment_is_array(bbox->second)) {
            const std::vector<std::string> elements = decode_json_array(bbox->second);
            // Upstream coerces a non-list/tuple via list(...) and keeps whatever
            // comes out; only well-formed 4-element coordinate lists are usable.
            if (elements.size() != 4) {
                throw std::invalid_argument("expected 4-element bbox_2d");
            }
            for (int i = 0; i < 4; ++i) {
                item.bbox[i] = int_fragment(elements[i], "bbox coordinate");
            }
        } else {
            // A scalar bbox has no usable shape upstream either (list(scalar)
            // raises); reject with the same intent.
            throw std::invalid_argument("expected list bbox_2d");
        }
    }
    const auto text = data.find("text_content");
    if (text != data.end() && !fragment_falsy(text->second)) {
        item.text_content = detail::fragment_to_py_str(text->second);
    }
    const auto quad = data.find("quad");
    if (quad != data.end() && !detail::fragment_is_null(quad->second)) {
        item.has_quad = true;
        item.quad = quad->second;
    }
    const auto valid = data.find("valid");
    if (valid != data.end() && !detail::fragment_is_null(valid->second)) {
        item.valid = valid->second == "true";
    }
    const auto bbox_match = data.find("bbox_match");
    if (bbox_match != data.end() && !detail::fragment_is_null(bbox_match->second)) {
        item.has_bbox_match = true;
        item.bbox_match = bbox_match->second;
    }
    const auto text_errors = data.find("text_errors");
    if (text_errors != data.end() && !detail::fragment_is_null(text_errors->second)) {
        item.has_text_errors = true;
        item.text_errors = text_errors->second;
    }
    return item;
}

OCRDenseItem OCRDenseItem::join(const std::vector<OCRDenseItem>& items,
                                const std::string& separator) {
    if (items.empty()) {
        OCRDenseItem empty;  // upstream: bbox [0,0,0,0], text "", valid=False
        empty.valid = false;
        return empty;
    }
    OCRDenseItem merged = items.front();
    merged.valid = true;
    for (std::size_t i = 1; i < items.size(); ++i) {
        merged.text_content += separator;
        merged.text_content += items[i].text_content;
        for (int k = 0; k < 4; ++k) {
            // bbox is (x0, y0, x1, y1): the lower corners take the min, the upper the max
            merged.bbox[k] = k < 2
                                 ? std::min(merged.bbox[k], items[i].bbox[k])
                                 : std::max(merged.bbox[k], items[i].bbox[k]);
        }
    }
    return merged;
}

std::string OCRDenseItem::to_dict_json() const {
    std::string out = "{\"bbox_2d\": [";
    for (int i = 0; i < 4; ++i) {
        if (i) {
            out += ", ";
        }
        out += std::to_string(bbox[i]);
    }
    out += "], \"text_content\": ";
    out += detail::py_json_quote(text_content);
    out += ", \"quad\": ";
    out += has_quad ? quad : "null";
    out += ", \"valid\": ";
    out += valid ? "true" : "false";
    out += ", \"bbox_match\": ";
    out += has_bbox_match ? bbox_match : "null";
    out += ", \"text_errors\": ";
    out += has_text_errors ? text_errors : "null";
    out.push_back('}');
    return out;
}

}  // namespace curator
