#include "curator/stages/synthetic/omni/utils/conversation.h"

#include <algorithm>
#include <stdexcept>

#include "curator/stages/detail/fragments.h"
#include "curator/stages/text/io/jsonl.h"

namespace curator {

using namespace detail;

namespace {

const char* media_type_name(Media::Kind kind) {
    switch (kind) {
        case Media::kImage: return "image";
        case Media::kVideo: return "video";
        case Media::kAudio: return "audio";
        default: return "";
    }
}

std::string media_class_name(Media::Kind kind) {
    switch (kind) {
        case Media::kImage: return "ImageMedia";
        case Media::kVideo: return "VideoMedia";
        case Media::kAudio: return "AudioMedia";
        default: return "";
    }
}

// Python truthiness of a raw JSON fragment (for the upstream `frag.get("t") or
// frag.get("type")`): null, false, numeric zero, empty string/array/object are falsy.
bool fragment_truthy(const std::string& f) {
    if (f == "null" || f == "false") {
        return false;
    }
    if (fragment_is_number(f)) {
        return fragment_to_double(f) != 0.0;
    }
    if (fragment_is_string(f)) {
        return decode_json_string(f).empty() == false;
    }
    if (fragment_is_array(f)) {
        return f != "[]";
    }
    if (fragment_is_object(f)) {
        return f != "{}";
    }
    return true;
}

// media_cls(**kwargs) with dataclass-generated errors: required "value", optional
// start_time/end_time for VideoMedia only.
Media make_media(Media::Kind kind, const JsonMap& kwargs) {
    Media media;
    media.kind = kind;
    const std::string class_name = media_class_name(kind);
    for (const auto& entry : kwargs) {
        const bool allowed = entry.first == "value" ||
                             (kind == Media::kVideo &&
                              (entry.first == "start_time" || entry.first == "end_time"));
        if (!allowed) {
            throw std::invalid_argument(class_name +
                                        ".__init__() got an unexpected keyword argument '" +
                                        entry.first + "'");
        }
    }
    const auto value = kwargs.find("value");
    if (value == kwargs.end()) {
        throw std::invalid_argument(class_name +
                                    ".__init__() missing 1 required keyword-only argument: 'value'");
    }
    media.media_value = value->second;
    if (kind == Media::kVideo) {
        const auto start = kwargs.find("start_time");
        media.has_start_time = start != kwargs.end();
        if (media.has_start_time) {
            media.start_time = start->second;
        }
        const auto end = kwargs.find("end_time");
        media.has_end_time = end != kwargs.end();
        if (media.has_end_time) {
            media.end_time = end->second;
        }
    }
    return media;
}

void append_media_json(std::string& out, const Media& media) {
    out += "{\"t\": ";
    out += detail::py_json_quote(media_type_name(media.kind));
    out += ", \"value\": ";
    out += detail::python_json_dumps(media.media_value);
    if (media.kind == Media::kVideo) {
        // dataclasses.asdict emits every declared field, null when unset.
        out += ", \"start_time\": ";
        out += media.has_start_time ? media.start_time : "null";
        out += ", \"end_time\": ";
        out += media.has_end_time ? media.end_time : "null";
    }
    out.push_back('}');
}

}  // namespace

std::string ConversationSample::to_dict_json() const {
    std::string out = "{\"conversation\": [";
    for (std::size_t i = 0; i < conversation.size(); ++i) {
        if (i) {
            out += ", ";
        }
        const Message& message = conversation[i];
        out += "{\"sender\": ";
        out += message.has_sender ? message.sender : "null";
        out += ", \"fragments\": [";
        for (std::size_t j = 0; j < message.fragments.size(); ++j) {
            if (j) {
                out += ", ";
            }
            const Media& media = message.fragments[j];
            if (media.kind == Media::kString) {
                out += detail::py_json_quote(media.text);
            } else {
                append_media_json(out, media);
            }
        }
        out += "]}";
    }
    out += "]}";
    return out;
}

ConversationSample ConversationSample::from_dict(const JsonMap& data) {
    ConversationSample sample;
    if (data.empty()) {
        return sample;
    }
    const auto conversation_it = data.find("conversation");
    if (conversation_it == data.end() || conversation_it->second == "null") {
        return sample;
    }
    const std::string& raw_conversation = conversation_it->second;
    if (!fragment_is_array(raw_conversation)) {
        throw std::invalid_argument("Expected 'conversation' to be a list, got " +
                                    detail::fragment_type_repr(raw_conversation));
    }
    for (const std::string& raw_message : decode_json_array(raw_conversation)) {
        if (!fragment_is_object(raw_message)) {
            throw std::invalid_argument("Expected conversation message to be a dict, got " +
                                        detail::fragment_type_repr(raw_message));
        }
        const JsonMap raw_msg = decode_json_object(raw_message);
        Message message;
        const auto sender = raw_msg.find("sender");
        if (sender != raw_msg.end()) {
            message.has_sender = true;
            message.sender = sender->second;
        }
        std::string raw_fragments = "[]";
        const auto fragments = raw_msg.find("fragments");
        if (fragments != raw_msg.end()) {
            raw_fragments = fragments->second;
        }
        if (!fragment_is_array(raw_fragments)) {
            throw std::invalid_argument("Expected message 'fragments' to be a list, got " +
                                        detail::fragment_type_repr(raw_fragments));
        }
        for (const std::string& raw_frag : decode_json_array(raw_fragments)) {
            if (fragment_is_string(raw_frag)) {
                Media media;
                media.kind = Media::kString;
                media.text = decode_json_string(raw_frag);
                message.fragments.push_back(std::move(media));
                continue;
            }
            if (!fragment_is_object(raw_frag)) {
                throw std::invalid_argument("Expected fragment to be a str or dict, got " +
                                            detail::fragment_type_repr(raw_frag));
            }
            const JsonMap frag = decode_json_object(raw_frag);
            // media_type = frag.get("t") or frag.get("type"); absent keys are None upstream.
            std::string media_type = "null";
            {
                const auto t = frag.find("t");
                const auto type = frag.find("type");
                if (t != frag.end() && fragment_truthy(t->second)) {
                    media_type = t->second;
                } else if (type != frag.end()) {
                    media_type = type->second;
                }
            }
            if (!fragment_is_string(media_type)) {
                throw std::invalid_argument("Expected media fragment to have a string 't', got " +
                                            detail::py_repr(media_type));
            }
            const std::string media_type_value = decode_json_string(media_type);
            Media::Kind kind;
            if (media_type_value == "image") {
                kind = Media::kImage;
            } else if (media_type_value == "video") {
                kind = Media::kVideo;
            } else if (media_type_value == "audio") {
                kind = Media::kAudio;
            } else {
                throw std::invalid_argument("Unknown media type " +
                                            detail::py_repr_string(media_type_value) +
                                            "; expected one of ['audio', 'image', 'video']");
            }
            JsonMap kwargs;
            for (const auto& entry : frag) {
                if (entry.first != "t" && entry.first != "type") {
                    kwargs[entry.first] = entry.second;
                }
            }
            message.fragments.push_back(make_media(kind, kwargs));
        }
        sample.conversation.push_back(std::move(message));
    }
    return sample;
}

}  // namespace curator
