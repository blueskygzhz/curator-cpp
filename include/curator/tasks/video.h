#ifndef CURATOR_TASKS_VIDEO_H
#define CURATOR_TASKS_VIDEO_H

#include <cstddef>
#include <string>

namespace curator {

// ---- tasks/video.py ------------------------------------------------------------------------
// Pure-logic subset of the upstream video containers. Frame buffers, numpy arrays and the
// ffmpeg-based metadata extraction are not portable; extract_metadata()/populate_metadata()
// throw the same "requires the upstream ... dependency" style error used elsewhere.

struct Clip {
    double span_start = 0;
    double span_end = 0;

    double duration() const { return span_end - span_start; }
};

struct ClipStats {
    long long num_filtered_by_motion = 0;
    long long num_filtered_by_aesthetic = 0;
    long long num_passed = 0;
    long long num_transcoded = 0;
    long long num_with_embeddings = 0;
    long long num_with_caption = 0;
    long long num_with_webp = 0;
    double total_clip_duration = 0.0;
    double max_clip_duration = 0.0;

    void combine(const ClipStats& other);
};

struct VideoMetadata {
    bool has_height = false;
    bool has_width = false;
    bool has_duration = false;
    bool has_framerate = false;
    bool has_num_frames = false;
    bool has_video_codec = false;
    bool has_pixel_format = false;
    bool has_audio_codec = false;
    bool has_bit_rate_k = false;
    bool has_size = false;
    long long height = 0;
    long long width = 0;
    double duration = 0.0;
    double framerate = 0.0;
    long long num_frames = 0;
    std::string video_codec;
    std::string pixel_format;
    std::string audio_codec;
    double bit_rate_k = 0.0;
    long long size = 0;
};

class Video {
public:
    VideoMetadata metadata;
    long long num_total_clips = 0;
    std::size_t clip_count = 0;
    std::size_t filtered_clip_count = 0;

    explicit Video(std::string input_video) : input_video_(std::move(input_video)) {}

    // 1.0 when num_total_clips == 0, else (clip_count + filtered_clip_count) / num_total_clips.
    double fraction() const;
    // 0 when metadata.size is unset; throws std::invalid_argument("metadata.duration is None")
    // when duration is unset; else duration / 300 * fraction().
    double weight() const;
    // Truthiness of height, width, duration, framerate, num_frames and video_codec.
    bool has_metadata() const;
    // False maps the upstream None; query has_pixel_format for the tri-state.
    bool is_10_bit_color() const;
    const std::string& input_path() const { return input_video_; }

    // Explicitly rejected: needs the upstream ffmpeg-based extract_video_metadata.
    void populate_metadata();

private:
    std::string input_video_;
};

}  // namespace curator

#endif
