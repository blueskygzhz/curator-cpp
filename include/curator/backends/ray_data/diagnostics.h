#ifndef CURATOR_BACKENDS_RAY_DATA_DIAGNOSTICS_H
#define CURATOR_BACKENDS_RAY_DATA_DIAGNOSTICS_H

#include <string>
#include <utility>
#include <vector>

namespace curator {

// Ports of the pure formatting helpers of upstream backends/ray_data/diagnostics.py. The
// install_* monkey-patching machinery needs the Ray runtime and is not ported; _milliseconds
// (a decimal-rounding helper used only by the patched internals) is not ported either.

// DiagnosticsInstallStatus (upstream StrEnum).
enum class DiagnosticsInstallStatus {
    kDisabled,
    kInstalled,
    kAlreadyInstalled,
    kNative,
    kUnsupported,
};

const char* const kRayDataDiagnosticsEnvVar = "NEMO_CURATOR_RAY_DATA_DIAGNOSTICS";
const char* const kSupportedRayVersion = "2.57.0";

// A logfmt field value: mirrors the upstream isinstance dispatch in format_logfmt_event
// (str -> json.dumps, None -> "null", bool -> lowercase, anything else -> str(value)).
struct LogFieldValue {
    enum Kind { kString, kNull, kBool, kLong, kDouble, kRaw };
    Kind kind = kNull;
    std::string text;       // kString (raw text) / kRaw (pre-rendered str(value))
    bool boolean = false;   // kBool
    long long integer = 0;  // kLong
    double number = 0.0;    // kDouble

    static LogFieldValue string(std::string value) {
        LogFieldValue field;
        field.kind = kString;
        field.text = std::move(value);
        return field;
    }
    static LogFieldValue null() { return LogFieldValue(); }
    static LogFieldValue bool_(bool value) {
        LogFieldValue field;
        field.kind = kBool;
        field.boolean = value;
        return field;
    }
    static LogFieldValue long_(long long value) {
        LogFieldValue field;
        field.kind = kLong;
        field.integer = value;
        return field;
    }
    static LogFieldValue double_(double value) {
        LogFieldValue field;
        field.kind = kDouble;
        field.number = value;
        return field;
    }
    static LogFieldValue raw(std::string rendered) {
        LogFieldValue field;
        field.kind = kRaw;
        field.text = std::move(rendered);
        return field;
    }
};

// format_logfmt_event(): "event key=value ..." with json.dumps escaping for strings.
std::string format_logfmt_event(const std::string& event,
                                const std::vector<std::pair<std::string, LogFieldValue>>& fields);

// execution_resource_fields(): flattens the four ExecutionResources scalars as
// "<prefix>_{cpu,gpu,heap_memory,object_store_memory}". has_resources=false mirrors an upstream
// None ExecutionResources; a null pointer mirrors a None attribute (every such value null).
std::vector<std::pair<std::string, LogFieldValue>> execution_resource_fields(
    const std::string& prefix, bool has_resources, const double* cpu, const double* gpu,
    const double* heap_memory, const double* object_store_memory);

}  // namespace curator

#endif
