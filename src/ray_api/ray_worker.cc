// Ray worker for curator-ray-api: the actor that runs one pipeline stage, built as a shared library
// that Ray workers load through code_search_path. The stage is shipped as a registry identity
// (class name + JSON config) and rebuilt with curator::build_stage, so a worker-run stage is exactly
// the stage the driver planned with.
//
// Batches cross the process boundary as JSONL text: this is the boundary the JSONL io layer already
// guarantees byte-parity on, and libray_api's msgpack serializer cannot carry a DocumentBatch.

#include "stage_actor.h"

#include "curator/stages/base.h"
#include "curator/stages/registry.h"
#include "curator/stages/text/io/jsonl.h"
#include "curator/tasks/document.h"

#include <ray/api.h>

#include <exception>
#include <memory>
#include <sstream>
#include <utility>

StageActor::StageActor(std::string class_name, std::string config_json)
    : class_name_(std::move(class_name)), config_json_(std::move(config_json)) {}

StageActor::~StageActor() = default;

StageActor* StageActor::FactoryCreate(std::string class_name, std::string config_json) {
    return new StageActor(std::move(class_name), std::move(config_json));
}

std::string StageActor::Init() {
    if (stage_ || !error_.empty()) {
        return error_;
    }
    try {
        stage_ = curator::build_stage(class_name_, config_json_);
    } catch (const std::exception& error) {
        error_ = std::string("cannot build stage ") + class_name_ + ": " + error.what();
        return error_;
    }
    return "";
}

std::string StageActor::ProcessBatch(std::string batch_jsonl) {
    if (!stage_) {
        const std::string build_error = Init();
        if (!build_error.empty()) {
            return "ERR\n" + build_error;
        }
    }
    curator::ProcessingStage* stage = stage_.get();
    try {
        if (!initialized_) {
            // setup() runs once per worker, like the upstream actor-level hook.
            stage->setup("");
            initialized_ = true;
        }
        std::istringstream input(batch_jsonl);
        curator::DocumentBatch batch = curator::read_jsonl(input);
        const std::vector<std::string> columns = batch.columns;
        curator::DocumentBatch output = stage->process_data(std::move(batch));
        // Keep the stage's column set when it produced one; an empty result must still emit the
        // schema the pipeline agreed on so the driver's column union is stable.
        if (output.columns.empty()) {
            output.columns = columns;
        }
        std::ostringstream text;
        curator::write_jsonl(output, text);
        return "OK\n" + text.str();
    } catch (const std::exception& error) {
        return std::string("ERR\n") + stage->class_name() + " failed: " + error.what();
    }
}

RAY_REMOTE(StageActor::FactoryCreate, &StageActor::Init, &StageActor::ProcessBatch);
