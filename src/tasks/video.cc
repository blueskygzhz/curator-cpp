// Port of the pure-logic parts of tasks/video.py (Clip arithmetic, ClipStats, Video).

#include "curator/tasks/video.h"

#include <stdexcept>
#include <utility>

namespace curator {

void ClipStats::combine(const ClipStats& other) {
    num_filtered_by_motion += other.num_filtered_by_motion;
    num_filtered_by_aesthetic += other.num_filtered_by_aesthetic;
    num_passed += other.num_passed;
    num_transcoded += other.num_transcoded;
    num_with_embeddings += other.num_with_embeddings;
    num_with_caption += other.num_with_caption;
    num_with_webp += other.num_with_webp;
    total_clip_duration += other.total_clip_duration;
    max_clip_duration = other.max_clip_duration > max_clip_duration ? other.max_clip_duration
                                                                    : max_clip_duration;
}

double Video::fraction() const {
    if (num_total_clips == 0) {
        return 1.0;
    }
    return static_cast<double>(clip_count + filtered_clip_count) /
           static_cast<double>(num_total_clips);
}

double Video::weight() const {
    if (!metadata.has_size) {
        return 0;
    }
    if (!metadata.has_duration) {
        throw std::invalid_argument("metadata.duration is None");
    }
    return metadata.duration / 300 * fraction();
}

bool Video::has_metadata() const {
    return metadata.height != 0 && metadata.width != 0 && metadata.duration != 0.0 &&
           metadata.framerate != 0.0 && metadata.num_frames != 0 && !metadata.video_codec.empty();
}

bool Video::is_10_bit_color() const {
    if (!metadata.has_pixel_format) {
        return false;  // upstream returns None; query has_pixel_format for the tri-state.
    }
    return metadata.pixel_format.find("10le") != std::string::npos ||
           metadata.pixel_format.find("10be") != std::string::npos;
}

void Video::populate_metadata() {
    throw std::runtime_error(
        "video metadata extraction requires the upstream ffmpeg-based extract_video_metadata "
        "dependency and is not available in the C++ port");
}

}  // namespace curator
