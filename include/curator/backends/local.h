#ifndef CURATOR_BACKENDS_LOCAL_H
#define CURATOR_BACKENDS_LOCAL_H

#include <cstddef>
#include <iosfwd>
#include <memory>
#include <string>
#include <unordered_set>
#include <vector>

namespace curator {

// Port-local sequential executor backend: the batch-processing chain the CLI runs in-process.
// This is the functional counterpart of the upstream distributed executors
// (backends/ray_actor_pool, backends/ray_data, ...), which require runtimes not available to
// the C++ port.

struct Document {
    std::string json;
    std::string text;
    std::size_t text_length;  // Unicode code points, not UTF-8 bytes.
};

class Stage {
public:
    virtual ~Stage() = default;
    virtual std::unique_ptr<Stage> new_run() const = 0;
    virtual bool keep(const Document& document) = 0;
};

class TextLengthFilter : public Stage {
public:
    TextLengthFilter(std::size_t minimum, std::size_t maximum);
    std::unique_ptr<Stage> new_run() const override;
    bool keep(const Document& document) override;

private:
    std::size_t minimum_;
    std::size_t maximum_;
};

class ExactDeduplication : public Stage {
public:
    std::unique_ptr<Stage> new_run() const override;
    bool keep(const Document& document) override;

private:
    std::unordered_set<std::string> seen_;
};

struct RunStats {
    std::size_t read;
    std::size_t written;
};

class LocalPipeline {
public:
    LocalPipeline& add_stage(std::unique_ptr<Stage> stage);
    RunStats run(std::istream& input, std::ostream& output,
                 const std::string& text_field = "text") const;

private:
    std::vector<std::unique_ptr<Stage>> stages_;
};

}  // namespace curator

#endif
