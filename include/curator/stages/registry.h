#ifndef CURATOR_STAGES_REGISTRY_H
#define CURATOR_STAGES_REGISTRY_H

#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "curator/stages/base.h"

namespace curator {

// Stage registry: (class name, JSON config object) -> executable ProcessingStage.
//
// The executors ship stages to workers as a name plus a raw JSON config object (the analogue of
// upstream's pickle-based starmap argument passing, which is not available across a C++ process
// boundary). Each backend calls build_stage() on the worker side, so the reconstructed stage must
// be identical to the one the driver planned with.
//
// Registered names are the upstream stage class names ("ScoreFilter", ...). Config keys follow the
// stage's own constructor arguments; unknown keys raise std::invalid_argument like a bad upstream
// __init__.

using StageFactory = std::function<std::shared_ptr<ProcessingStage>(const std::string& config_json)>;

// Registers a factory under `class_name`; re-registering a name replaces the previous factory
// (built-in registrations happen once at static init, user stages may override them).
void register_stage(const std::string& class_name, StageFactory factory);

// Registers the built-in stages. Idempotent; also run automatically on first build_stage().
void register_builtin_stages();

// Rebuilds a stage from its class name and a raw JSON object fragment. Throws
// std::invalid_argument for an unregistered name or a malformed config.
std::shared_ptr<ProcessingStage> build_stage(const std::string& class_name,
                                             const std::string& config_json);

// Registered class names, sorted (diagnostics and "unknown stage" messages).
std::vector<std::string> registered_stage_names();

}  // namespace curator

#endif
