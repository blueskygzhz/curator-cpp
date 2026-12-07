// Ports of the pure formatting helpers of upstream backends/ray_data/diagnostics.py.

#include "curator/backends/ray_data/diagnostics.h"

#include "curator/backends/utils.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/text/io/jsonl.h"

#include <sstream>

namespace curator {

std::string format_logfmt_event(const std::string& event,
                                const std::vector<std::pair<std::string, LogFieldValue>>& fields) {
    std::string out = event;
    for (const auto& entry : fields) {
        const LogFieldValue& value = entry.second;
        std::string formatted;
        switch (value.kind) {
            case LogFieldValue::kString:
                // upstream json.dumps(value): ensure_ascii=True, '/' not escaped.
                formatted = detail::py_json_quote_ascii(value.text);
                break;
            case LogFieldValue::kNull:
                formatted = "null";
                break;
            case LogFieldValue::kBool:
                formatted = value.boolean ? "true" : "false";
                break;
            case LogFieldValue::kLong:
                formatted = std::to_string(value.integer);
                break;
            case LogFieldValue::kDouble:
                formatted = py_float_repr(value.number);
                break;
            case LogFieldValue::kRaw:
                formatted = value.text;
                break;
        }
        out.push_back(' ');
        out += entry.first;
        out.push_back('=');
        out += formatted;
    }
    return out;
}

std::vector<std::pair<std::string, LogFieldValue>> execution_resource_fields(
    const std::string& prefix, bool has_resources, const double* cpu, const double* gpu,
    const double* heap_memory, const double* object_store_memory) {
    const LogFieldValue none = LogFieldValue::null();
    const LogFieldValue cpu_value =
        has_resources && cpu != nullptr ? LogFieldValue::double_(*cpu) : none;
    const LogFieldValue gpu_value =
        has_resources && gpu != nullptr ? LogFieldValue::double_(*gpu) : none;
    const LogFieldValue heap_value =
        has_resources && heap_memory != nullptr ? LogFieldValue::double_(*heap_memory) : none;
    const LogFieldValue object_store_value = has_resources && object_store_memory != nullptr
        ? LogFieldValue::double_(*object_store_memory)
        : none;
    return {{prefix + "_cpu", cpu_value},
            {prefix + "_gpu", gpu_value},
            {prefix + "_heap_memory", heap_value},
            {prefix + "_object_store_memory", object_store_value}};
}

}  // namespace curator
