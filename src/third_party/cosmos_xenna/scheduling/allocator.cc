// Port of cosmos-xenna v0.2.0 src/pipelines/private/scheduling/allocator.rs (the part before its #[cfg(test)]
// module). Scope, error model and deviations are documented in allocator.h.

#include "curator/third_party/cosmos_xenna/scheduling/allocator.h"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <stdexcept>
#include <utility>

namespace curator {
namespace cosmos_xenna {
namespace scheduling {

namespace {

// Rust panics (expect/unwrap/index) are reported as std::logic_error (see resources.cc).
[[noreturn]] void panic(const char* message) { throw std::logic_error(message); }

// Rust format!("{:.2}", x) for f32.
std::string format_fixed2(float value) {
    if (std::isnan(value)) {
        return "NaN";
    }
    if (std::isinf(value)) {
        return value > 0 ? "inf" : "-inf";
    }
    char buf[512];
    std::snprintf(buf, sizeof buf, "%.2f", static_cast<double>(value));
    return buf;
}

// create_bar_chart from allocator.rs.
std::string create_bar_chart(float used, float total, std::size_t width) {
    if (total <= 0.0f) {
        return "[" + std::string(width, '-') + "] " + format_fixed2(used) + "/" + format_fixed2(total);
    }
    float ratio = used / total;
    // f32::clamp(0.0, 1.0): NaN is kept as NaN.
    if (ratio < 0.0f) {
        ratio = 0.0f;
    } else if (ratio > 1.0f) {
        ratio = 1.0f;
    }
    // Rust `as usize` saturates and maps NaN to 0; after the clamp the value is in [0, width] or NaN.
    const float scaled = ratio * static_cast<float>(width);
    const std::size_t filled = std::isnan(scaled) ? 0 : static_cast<std::size_t>(scaled);
    return "[" + std::string(filled, '#') + std::string(width - filled, '-') + "] " + format_fixed2(used) + "/" +
           format_fixed2(total);
}

// Number of Unicode code points (for column widths).
std::size_t display_width(const std::string& text) {
    std::size_t width = 0;
    for (unsigned char c : text) {
        if ((c & 0xC0) != 0x80) {
            ++width;
        }
    }
    return width;
}

std::string table_border(const std::vector<std::size_t>& widths) {
    std::string line = "+";
    for (std::size_t width : widths) {
        line += std::string(width + 2, '-') + "+";
    }
    return line;
}

std::string table_row(const std::vector<std::string>& cells, const std::vector<std::size_t>& widths) {
    std::string line = "|";
    for (std::size_t i = 0; i < cells.size(); ++i) {
        line += " " + cells[i] + std::string(widths[i] - display_width(cells[i]), ' ') + " |";
    }
    return line;
}

// Plain ASCII replacement for comfy_table (see allocator.h).
std::string render_table(const std::vector<std::string>& header, const std::vector<std::vector<std::string>>& rows) {
    std::vector<std::size_t> widths(header.size(), 0);
    for (std::size_t i = 0; i < header.size(); ++i) {
        widths[i] = display_width(header[i]);
    }
    for (const auto& row : rows) {
        for (std::size_t i = 0; i < row.size(); ++i) {
            widths[i] = std::max(widths[i], display_width(row[i]));
        }
    }
    const std::string border = table_border(widths);
    std::string out = border + "\n" + table_row(header, widths) + "\n" + border + "\n";
    for (const auto& row : rows) {
        out += table_row(row, widths) + "\n";
    }
    out += border;
    return out;
}

}  // namespace

// --------------------
// WorkerAllocatorError
// --------------------

WorkerAllocatorError::WorkerAllocatorError(Kind kind, std::string worker_id,
                                           std::shared_ptr<const AllocationError> allocation_error,
                                           std::string message)
    : kind_(kind),
      worker_id_(std::move(worker_id)),
      allocation_error_(std::move(allocation_error)),
      message_(std::move(message)) {}

WorkerAllocatorError WorkerAllocatorError::duplicate_worker_id(std::string worker_id) {
    std::string message = "Worker id already exists: " + worker_id;
    return WorkerAllocatorError(Kind::DuplicateWorkerId, std::move(worker_id), nullptr, std::move(message));
}

WorkerAllocatorError WorkerAllocatorError::worker_not_found(std::string worker_id) {
    std::string message = "Worker not found: " + worker_id;
    return WorkerAllocatorError(Kind::WorkerNotFound, std::move(worker_id), nullptr, std::move(message));
}

WorkerAllocatorError WorkerAllocatorError::allocation(const AllocationError& error) {
    std::string message = std::string("Allocation error: ") + error.what();
    return WorkerAllocatorError(Kind::Allocation, std::string(), std::make_shared<const AllocationError>(error),
                                std::move(message));
}

// --------------------
// WorkerAllocator
// --------------------

WorkerAllocator::WorkerAllocator(ClusterResources cluster) : cluster_resources(std::move(cluster)) {}

WorkerAllocator::WorkerAllocator(ClusterResources cluster, std::vector<WorkerGroup> workers)
    : cluster_resources(std::move(cluster)) {
    add_workers(std::move(workers));
}

std::size_t WorkerAllocator::num_nodes() const { return cluster_resources.nodes.size(); }

void WorkerAllocator::ensure_worker_id_absent(const std::string& worker_id) const {
    // The Rust code searches every stage (its TODO asks for an index; there is none here either).
    for (const auto& stage : stages_state) {
        if (stage.second.by_id.count(worker_id) != 0) {
            throw WorkerAllocatorError::duplicate_worker_id(worker_id);
        }
    }
}

void WorkerAllocator::add_worker(WorkerGroup worker) {
    ensure_worker_id_absent(worker.id);

    // Allocate resources on the node(s); allocate_multiple rolls back its own partial work.
    try {
        cluster_resources.allocate_multiple(worker.allocations);
    } catch (const AllocationError& error) {
        throw WorkerAllocatorError::allocation(error);
    }

    // Track in the stage index.
    std::string stage_name = worker.stage_name;
    std::string worker_id = worker.id;
    stages_state[stage_name].by_id[worker_id] = std::move(worker);
}

void WorkerAllocator::add_workers(std::vector<WorkerGroup> workers) {
    // Fast duplicate detection within the provided batch.
    std::set<std::string> seen_ids;
    for (const auto& worker : workers) {
        if (!seen_ids.insert(worker.id).second) {
            throw WorkerAllocatorError::duplicate_worker_id(worker.id);
        }
    }

    // None of these IDs may already exist in the allocator.
    for (const auto& worker : workers) {
        ensure_worker_id_absent(worker.id);
    }

    // Add each worker; if one fails, roll back the ones already added.
    std::vector<std::string> added_ids;
    for (auto& worker : workers) {
        std::string worker_id = worker.id;
        try {
            add_worker(std::move(worker));
        } catch (const WorkerAllocatorError&) {
            for (const auto& added_id : added_ids) {
                try {
                    remove_worker(added_id);  // Rust: let _ = self.remove_worker(..)
                } catch (const WorkerAllocatorError&) {
                }
            }
            throw;
        }
        added_ids.push_back(worker_id);
    }
}

const WorkerGroup* WorkerAllocator::find_worker(const std::string& worker_id) const {
    for (const auto& stage : stages_state) {
        auto found = stage.second.by_id.find(worker_id);
        if (found != stage.second.by_id.end()) {
            return &found->second;
        }
    }
    return nullptr;
}

const WorkerGroup& WorkerAllocator::get_worker(const std::string& worker_id) const {
    const WorkerGroup* found = find_worker(worker_id);
    if (found == nullptr) {
        throw WorkerAllocatorError::worker_not_found(worker_id);
    }
    return *found;
}

WorkerGroup WorkerAllocator::remove_worker(const std::string& worker_id) {
    // Copy the stage name and allocations before any state changes.
    const WorkerGroup* found = find_worker(worker_id);
    if (found == nullptr) {
        throw WorkerAllocatorError::worker_not_found(worker_id);
    }
    const std::string stage_name = found->stage_name;
    const std::vector<WorkerResources> allocations = found->allocations;

    // Release allocations.
    try {
        cluster_resources.release_allocations(allocations);
    } catch (const AllocationError& error) {
        throw WorkerAllocatorError::allocation(error);
    }

    // Remove from the stage state (the stage entry itself stays, as in Rust).
    auto stage_it = stages_state.find(stage_name);
    if (stage_it == stages_state.end()) {
        panic("stage exists");
    }
    auto worker_it = stage_it->second.by_id.find(worker_id);
    if (worker_it == stage_it->second.by_id.end()) {
        panic("worker exists");
    }
    WorkerGroup removed = std::move(worker_it->second);
    stage_it->second.by_id.erase(worker_it);
    return removed;
}

void WorkerAllocator::delete_workers(const std::vector<std::string>& worker_ids) {
    // Delete each worker; if one fails, re-add those already deleted and rethrow.
    std::vector<WorkerGroup> deleted_workers;
    for (const auto& worker_id : worker_ids) {
        try {
            deleted_workers.push_back(remove_worker(worker_id));
        } catch (const WorkerAllocatorError&) {
            for (auto& worker : deleted_workers) {
                try {
                    add_worker(std::move(worker));  // Rust: let _ = self.add_worker(w)
                } catch (const WorkerAllocatorError&) {
                }
            }
            throw;
        }
    }
}

ClusterResources& WorkerAllocator::get_mut_cluster_resources() { return cluster_resources; }

const ClusterResources& WorkerAllocator::get_cluster_resources() const { return cluster_resources; }

std::vector<WorkerGroup> WorkerAllocator::get_workers() const {
    std::vector<WorkerGroup> out;
    for (const auto& stage : stages_state) {
        for (const auto& entry : stage.second.by_id) {
            out.push_back(entry.second);
        }
    }
    return out;
}

std::map<std::string, std::size_t> WorkerAllocator::get_num_workers_per_stage() const {
    std::map<std::string, std::size_t> out;
    for (const auto& stage : stages_state) {
        out[stage.first] = stage.second.by_id.size();
    }
    return out;
}

OptionalNodeId WorkerAllocator::calculate_lowest_allocated_node_by_cpu() const {
    const std::map<std::string, float> utils = calculate_node_cpu_utilizations();
    OptionalNodeId result;
    float best = 0.0f;
    // Iterator::min_by keeps the accumulated element unless it compares Greater than the new one (partial_cmp,
    // with NaN treated as Equal). `best > value` is false for NaN, so the first element is kept, as in Rust.
    for (const auto& entry : utils) {
        if (!result.has_value) {
            result.has_value = true;
            result.node_id = entry.first;
            best = entry.second;
        } else if (best > entry.second) {
            result.node_id = entry.first;
            best = entry.second;
        }
    }
    return result;
}

std::map<std::string, float> WorkerAllocator::calculate_node_cpu_utilizations() const {
    std::map<std::string, float> utilizations;
    for (const auto& entry : cluster_resources.nodes) {
        const NodeResources& node = entry.second;
        // Rust: node.total_cpus > 0.0 (compares the fixed-point value, so the bit pattern is enough).
        const float utilization = node.total_cpus > FixedUtil::zero()
                                      ? node.used_cpus.to_f32() / node.total_cpus.to_f32()
                                      : 0.0f;
        utilizations[entry.first] = utilization;
    }
    return utilizations;
}

std::string WorkerAllocator::make_detailed_utilization_table() const {
    const std::vector<std::string> header = {"Component", "Utilization"};
    std::vector<std::vector<std::string>> rows;

    // Rust enumerates a HashMap here; the C++ map is ordered by node id, so node 0 is the lowest id.
    std::size_t node_index = 0;
    for (const auto& entry : cluster_resources.nodes) {
        const NodeResources& node = entry.second;
        const std::string cpu_bar = create_bar_chart(node.used_cpus.to_f32(), node.total_cpus.to_f32(), 20);
        rows.push_back({"Node " + std::to_string(node_index), "CPUs: " + cpu_bar});

        for (std::size_t i = 0; i < node.gpus.size(); ++i) {
            const std::string gpu_bar = create_bar_chart(node.gpus[i].used_fraction.to_f32(), 1.0f, 20);
            rows.push_back({"  GPU " + std::to_string(i), "GPU: " + gpu_bar});
        }
        ++node_index;
    }

    return render_table(header, rows);
}

std::size_t WorkerAllocator::get_gpu_index(const std::string& node_id, std::size_t gpu_offset) const {
    auto node = cluster_resources.nodes.find(node_id);
    if (node == cluster_resources.nodes.end()) {
        panic("node not found");
    }
    const std::vector<GpuResources>& gpus = node->second.gpus;
    if (gpu_offset >= gpus.size()) {
        panic("gpu not found");
    }
    return static_cast<std::size_t>(gpus[gpu_offset].index);
}

std::vector<WorkerGroup> WorkerAllocator::get_workers_in_stage(const std::string& stage_name) const {
    std::vector<WorkerGroup> out;
    auto stage = stages_state.find(stage_name);
    if (stage != stages_state.end()) {
        for (const auto& entry : stage->second.by_id) {
            out.push_back(entry.second);
        }
    }
    return out;
}

}  // namespace scheduling
}  // namespace cosmos_xenna
}  // namespace curator
