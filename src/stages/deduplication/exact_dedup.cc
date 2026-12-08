#include "curator/stages/deduplication/exact_dedup.h"

#include "detail/cudf_lowercase_data.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/text/io/jsonl.h"
#include "detail/md5.h"

#include <algorithm>
#include <array>
#include <cmath>
#include <limits>
#include <locale>
#include <sstream>
#include <stdexcept>
#include <unordered_set>

namespace curator {
namespace {

struct DigestHash {
    std::size_t operator()(const detail::Md5Digest& digest) const {
        return digest[0];
    }
};

const std::string& field_value(const DocumentBatch::Record& record, const std::string& key) {
    const auto field = record.find(key);
    if (field == record.end()) {
        throw std::invalid_argument("missing field: " + key);
    }
    return field->second;
}

std::int64_t integer_id(const std::string& json) {
    std::istringstream input(json);
    input.imbue(std::locale::classic());
    input >> std::ws;
    const auto first = input.peek();
    std::int64_t id;
    if ((first != '-' && (first < '0' || first > '9')) || !(input >> id) || !(input >> std::ws).eof()) {
        throw std::invalid_argument("ID must be a signed 64-bit JSON integer");
    }
    return id;
}

const char* const auto_id_field = "_curator_dedup_id";

std::uint32_t rotate_left(std::uint32_t value, unsigned shift) {
    return (value << shift) | (value >> (32 - shift));
}

std::string file_group_uuid(const std::vector<std::string>& paths) {
    // UUIDv5 uses SHA-1 of the network-byte-order URL namespace and the name.
    const unsigned char url_namespace[] = {
        0x6b, 0xa7, 0xb8, 0x11, 0x9d, 0xad, 0x11, 0xd1, 0x80, 0xb4, 0x00, 0xc0, 0x4f, 0xd4, 0x30, 0xc8,
    };
    std::vector<unsigned char> bytes(url_namespace, url_namespace + sizeof(url_namespace));
    for (std::size_t i = 0; i < paths.size(); ++i) {
        if (i) {
            bytes.push_back(';');
        }
        bytes.insert(bytes.end(), paths[i].begin(), paths[i].end());
    }
    const auto bit_length = static_cast<std::uint64_t>(bytes.size()) * 8;
    bytes.push_back(0x80);
    while (bytes.size() % 64 != 56) {
        bytes.push_back(0);
    }
    for (int i = 56; i >= 0; i -= 8) {
        bytes.push_back(static_cast<unsigned char>(bit_length >> i));
    }
    std::array<std::uint32_t, 5> hash{{0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476, 0xc3d2e1f0}};
    for (std::size_t pos = 0; pos < bytes.size(); pos += 64) {
        std::uint32_t word[80] = {};
        for (unsigned i = 0; i < 64; ++i) {
            word[i / 4] = (word[i / 4] << 8) | bytes[pos + i];
        }
        for (unsigned i = 16; i < 80; ++i) {
            word[i] = rotate_left(word[i - 3] ^ word[i - 8] ^ word[i - 14] ^ word[i - 16], 1);
        }
        const std::uint32_t constants[] = {0x5a827999, 0x6ed9eba1, 0x8f1bbcdc, 0xca62c1d6};
        auto a = hash[0], b = hash[1], c = hash[2], d = hash[3], e = hash[4];
        for (unsigned i = 0; i < 80; ++i) {
            const auto round = i / 20;
            const auto f = round == 0 ? ((b & c) | (~b & d)) : round == 2 ? ((b & c) | (b & d) | (c & d)) : (b ^ c ^ d);
            const auto next = rotate_left(a, 5) + f + e + constants[round] + word[i];
            e = d;
            d = c;
            c = rotate_left(b, 30);
            b = a;
            a = next;
        }
        hash[0] += a;
        hash[1] += b;
        hash[2] += c;
        hash[3] += d;
        hash[4] += e;
    }
    std::string uuid;
    const char* hex = "0123456789abcdef";
    for (unsigned i = 0; i < 16; ++i) {
        if (i == 4 || i == 6 || i == 8 || i == 10) {
            uuid.push_back('-');
        }
        auto byte = (hash[i / 4] >> (8 * (3 - i % 4))) & 0xff;
        if (i == 6) {
            byte = (byte & 0xf) | 0x50;
        } else if (i == 8) {
            byte = (byte & 0x3f) | 0x80;
        }
        uuid.push_back(hex[byte >> 4]);
        uuid.push_back(hex[byte & 0xf]);
    }
    return uuid;
}

bool has_column(const DocumentBatch& batch, const std::string& field) {
    return std::find(batch.columns.begin(), batch.columns.end(), field) != batch.columns.end();
}

void validate_group(const std::vector<std::string>& paths) {
    if (paths.empty() || std::any_of(paths.begin(), paths.end(), [](const std::string& p) { return p.empty(); })) {
        throw std::invalid_argument("automatic IDs require a nonempty file group");
    }
}

void append_ids(DocumentBatch& batch, std::int64_t start) {
    batch.columns.push_back(auto_id_field);
    for (std::size_t i = 0; i < batch.records.size(); ++i) {
        batch.records[i][auto_id_field] = std::to_string(start);
        if (i + 1 < batch.records.size()) {
            ++start;
        }
    }
}

bool is_null(const std::string& json) {
    const auto start = json.find_first_not_of(" \t\r\n");
    return start != std::string::npos && json.compare(start, 4, "null") == 0 &&
           json.find_first_not_of(" \t\r\n", start + 4) == std::string::npos;
}

void append_bmp_utf8(std::string& out, unsigned code) {
    if (code < 0x80) {
        out.push_back(static_cast<char>(code));
        return;
    }
    if (code < 0x800) {
        out.push_back(static_cast<char>(0xc0 | (code >> 6)));
    } else {
        out.push_back(static_cast<char>(0xe0 | (code >> 12)));
        out.push_back(static_cast<char>(0x80 | ((code >> 6) & 0x3f)));
    }
    out.push_back(static_cast<char>(0x80 | (code & 0x3f)));
}

// Called only with UTF-8 validated by decode_json_string.
std::string normalize_hash_text(const std::string& text) {
    std::string out;
    out.reserve(text.size());
    bool pending_space = false;
    for (std::size_t i = 0; i < text.size();) {
        const auto start = i;
        const auto lead = static_cast<unsigned char>(text[i++]);
        // libcudf IS_SPACE: tab through carriage return and space only (the port
        // previously folded every control character <= 0x20, a superset of cuDF).
        if ((lead >= 0x09 && lead <= 0x0d) || lead == 0x20) {
            pending_space = !out.empty();
            continue;
        }
        if (pending_space) {
            out.push_back(' ');
            pending_space = false;
        }
        if (lead < 0x80) {
            out.push_back(static_cast<char>(lead >= 'A' && lead <= 'Z' ? lead + ('a' - 'A') : lead));
            continue;
        }
        if (lead >= 0xf0) {
            i += 3;
            out.append(text, start, 4);
            continue;
        }
        const unsigned trailing = lead < 0xe0 ? 1 : 2;
        unsigned code = lead & (trailing == 1 ? 0x1f : 0x0f);
        for (unsigned k = 0; k < trailing; ++k) {
            code = (code << 6) | (static_cast<unsigned char>(text[i++]) & 0x3f);
        }
        const auto& expansion = detail::lowercase_expansions[0];
        if (expansion.code == code) {
            for (unsigned k = 0; k < expansion.count; ++k) {
                append_bmp_utf8(out, expansion.replacement[k]);
            }
            continue;
        }
        const auto* first = detail::lowercase_ranges;
        const auto* last = first + sizeof(detail::lowercase_ranges) / sizeof(*first);
        const auto* range = std::lower_bound(first, last, code,
            [](const detail::LowercaseRange& r, unsigned cp) { return r.last < cp; });
        if (range != last && code >= range->first && (code - range->first) % range->stride == 0) {
            append_bmp_utf8(out, static_cast<unsigned>(static_cast<int>(code) + range->delta));
        } else {
            out.append(text, start, i - start);
        }
    }
    return out;
}

}  // namespace

DocumentBatch exact_duplicate_ids(const DocumentBatch& batch, const std::string& id_field,
                                  const std::string& text_field, bool normalize_text) {
    if (id_field.empty() || text_field.empty() || id_field == text_field) {
        throw std::invalid_argument("deduplication requires distinct, nonempty ID and text fields");
    }
    std::unordered_set<std::int64_t> unique_ids;
    std::unordered_set<detail::Md5Digest, DigestHash> seen;
    std::vector<std::int64_t> removals;
    for (std::size_t i = 0; i < batch.records.size(); ++i) {
        const auto& record = batch.records[i];
        try {
            const auto id = integer_id(field_value(record, id_field));
            if (!unique_ids.insert(id).second) {
                throw std::invalid_argument("repeated ID: " + std::to_string(id));
            }
            auto text = decode_json_string(field_value(record, text_field));
            if (normalize_text) {
                text = normalize_hash_text(text);
            }
            if (!seen.insert(detail::md5(text)).second) {
                removals.push_back(id);
            }
        } catch (const std::invalid_argument& error) {
            throw std::invalid_argument("record " + std::to_string(i + 1) + ": " + error.what());
        }
    }
    std::sort(removals.begin(), removals.end());
    DocumentBatch result;
    result.columns.push_back(id_field);
    result.records.reserve(removals.size());
    for (const auto id : removals) {
        result.records.push_back({{id_field, std::to_string(id)}});
    }
    return result;
}

ExactDedupResult exact_duplicate_ids_auto(DocumentBatch batch, const std::vector<std::string>& paths,
                                          const std::string& text_field, bool normalize_text) {
    validate_group(paths);
    if (text_field == auto_id_field) {
        throw std::invalid_argument("text field conflicts with the automatic ID field");
    }
    if (has_column(batch, auto_id_field)) {
        return {exact_duplicate_ids(batch, auto_id_field, text_field, normalize_text),
                "{\"next_id\":0,\"batch_registry\":{}}"};
    }
    if (batch.records.size() > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
        throw std::overflow_error("too many records for automatic IDs");
    }
    append_ids(batch, 0);
    const auto count = static_cast<std::int64_t>(batch.records.size());
    return {exact_duplicate_ids(batch, auto_id_field, text_field, normalize_text),
            "{\"next_id\":" + std::to_string(count) + ",\"batch_registry\":{\"" + file_group_uuid(paths) +
            "\":[0," + std::to_string(count - 1) + "]}}"};
}

DocumentBatch assign_dedup_ids(DocumentBatch batch, const std::vector<std::string>& paths,
                               const std::string& registry_json) {
    if (has_column(batch, auto_id_field)) {
        return batch;
    }
    validate_group(paths);
    const auto registry = decode_json_object(registry_json);
    integer_id(field_value(registry, "next_id"));
    const auto groups = decode_json_object(field_value(registry, "batch_registry"));
    const auto group = groups.find(file_group_uuid(paths));
    if (group == groups.end()) {
        throw std::invalid_argument("ordered input file group not found in ID registry");
    }
    const auto range = decode_json_array(group->second);
    if (range.size() != 2) {
        throw std::invalid_argument("ID registry group must contain two inclusive bounds");
    }
    const auto first = integer_id(range[0]);
    const auto last = integer_id(range[1]);
    // Compare distances without signed overflow, including negative start IDs.
    const auto distance = static_cast<std::uint64_t>(last) - static_cast<std::uint64_t>(first);
    if (batch.records.empty() ? (last == std::numeric_limits<std::int64_t>::max() || first != last + 1)
                              : (first > last || distance != batch.records.size() - 1)) {
        throw std::invalid_argument("ID registry range does not match the input row count");
    }
    append_ids(batch, first);
    return batch;
}

DocumentBatch exact_dedup_whole_input(DocumentBatch batch, const std::string& text_field, bool normalize_text) {
    if (text_field == auto_id_field) {
        throw std::invalid_argument("text field conflicts with the automatic ID field");
    }
    if (has_column(batch, auto_id_field)) {
        throw std::invalid_argument("input already has the internal dedup ID column");
    }
    if (batch.records.size() > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max())) {
        throw std::overflow_error("too many records for automatic IDs");
    }
    append_ids(batch, 0);
    const DocumentBatch removals = exact_duplicate_ids(batch, auto_id_field, text_field, normalize_text);
    return remove_duplicate_ids(std::move(batch), removals, auto_id_field, auto_id_field, true);
}

DocumentBatch remove_duplicate_ids(DocumentBatch batch, const DocumentBatch& removal_ids,
                                   const std::string& id_field, const std::string& duplicate_id_field,
                                   bool drop_id_field) {
    if (id_field.empty() || !has_column(batch, id_field)) {
        throw std::invalid_argument("missing input ID column: " + id_field);
    }
    if (duplicate_id_field.empty() || (!removal_ids.records.empty() && !has_column(removal_ids, duplicate_id_field))) {
        throw std::invalid_argument("missing removal ID column: " + duplicate_id_field);
    }
    std::unordered_set<std::int64_t> ids;
    for (std::size_t i = 0; i < removal_ids.records.size(); ++i) {
        try {
            const auto& record = removal_ids.records[i];
            const auto value = record.find(duplicate_id_field);
            if (value != record.end() && !is_null(value->second)) {
                ids.insert(integer_id(value->second));
            }
        } catch (const std::invalid_argument& error) {
            throw std::invalid_argument("removal record " + std::to_string(i + 1) + ": " + error.what());
        }
    }
    std::size_t kept = 0;
    for (std::size_t i = 0; i < batch.records.size(); ++i) {
        auto& record = batch.records[i];
        const auto id = record.find(id_field);
        try {
            if (id == record.end() || is_null(id->second)) {
                // pandas isin keeps null and missing ids.
            } else if (detail::fragment_is_number(id->second) && !detail::fragment_is_int(id->second)) {
                // A pandas float64 id column (promoted by a null or float in the data)
                // compares numerically in isin: integral floats match the int removal
                // ids, non-integral floats never match and the row is kept.
                const double value = std::strtod(id->second.c_str(), nullptr);
                if (value >= -0x1p63 && value < 0x1p63 && std::floor(value) == value &&
                    ids.count(static_cast<std::int64_t>(value))) {
                    continue;
                }
            } else if (ids.count(integer_id(id->second))) {
                continue;
            }
        } catch (const std::invalid_argument& error) {
            throw std::invalid_argument("input record " + std::to_string(i + 1) + ": " + error.what());
        }
        if (drop_id_field && id != record.end()) {
            record.erase(id);
        }
        if (kept != i) {
            batch.records[kept] = std::move(record);
        }
        ++kept;
    }
    batch.records.resize(kept);
    if (drop_id_field) {
        batch.columns.erase(std::remove(batch.columns.begin(), batch.columns.end(), id_field), batch.columns.end());
    }
    return batch;
}

}  // namespace curator
