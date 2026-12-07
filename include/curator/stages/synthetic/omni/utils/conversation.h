#ifndef CURATOR_STAGES_SYNTHETIC_OMNI_UTILS_CONVERSATION_H
#define CURATOR_STAGES_SYNTHETIC_OMNI_UTILS_CONVERSATION_H

#include <string>
#include <utility>
#include <vector>

#include "curator/backends/utils.h"

namespace curator {

// Port of nemo_curator/stages/synthetic/omni/utils/conversation.py: the
// ConversationSample/Message/Media dataclasses and their to_dict/from_dict
// (de)serialization. Values that upstream keeps untyped (sender, media fields)
// are carried as raw JSON fragments so round-trips preserve them exactly.
// Upstream TypeError/ValueError messages are preserved verbatim; both map to
// std::invalid_argument here.
//
// Documented deviations:
//   - from_dict takes the port's raw-fragment object (JsonMap) instead of a
//     Python dict; "conversation"/"fragments" must be JSON arrays and each
//     message/media fragment a JSON object, matching upstream's isinstance checks.
//   - to_dict returns the serialized JSON object text; upstream returns a dict.

struct Media {
    // kString: a plain text fragment; otherwise one of the three media kinds.
    enum Kind { kString, kImage, kVideo, kAudio } kind = kString;

    std::string text;          // kString: decoded text.
    std::string media_value;   // media kinds: raw fragment of the "value" field.
    // VideoMedia-only optional fields (raw fragments; "null" when explicitly null).
    bool has_start_time = false;
    std::string start_time;
    bool has_end_time = false;
    std::string end_time;
};

struct Message {
    bool has_sender = false;   // absent -> upstream .get("sender") is None.
    std::string sender;        // raw fragment of any JSON value.
    std::vector<Media> fragments;
};

struct ConversationSample {
    std::vector<Message> conversation;

    std::string to_dict_json() const;
    static ConversationSample from_dict(const JsonMap& data);
};

}  // namespace curator

#endif  // CURATOR_STAGES_SYNTHETIC_OMNI_UTILS_CONVERSATION_H
