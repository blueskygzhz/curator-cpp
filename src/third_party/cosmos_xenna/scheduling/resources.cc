// Port of cosmos-xenna v0.2.0 scheduling/resources.rs (the part before its #[cfg(test)] module).
// Scope, error model and deviations are documented in resources.h.

#include "curator/third_party/cosmos_xenna/scheduling/resources.h"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <random>
#include <stdexcept>

namespace curator {
namespace cosmos_xenna {
namespace scheduling {

namespace {

// In Rust these literals are f32 (they are compared with f32 values): `1.0 - 1e-6` and `1e-6`.
constexpr float kApproxEpsilon = 1e-6f;
constexpr float kOneMinusApproxEpsilon = 1.0f - 1e-6f;

// approx 0.5.1, AbsDiffEq for f32: abs(self - other) <= epsilon.
bool abs_diff_eq(float a, float b, float epsilon) {
    const float difference = a - b;
    return std::fabs(difference) <= epsilon;
}

// Rust `f32 as usize`: saturating, NaN and negatives give 0.
std::size_t saturating_f32_to_size(float x) {
    if (!(x > 0.0f)) {
        return 0;
    }
    if (x >= static_cast<float>(std::numeric_limits<std::size_t>::max())) {
        return std::numeric_limits<std::size_t>::max();
    }
    return static_cast<std::size_t>(x);
}

// Rust `f32 as u8`: saturating, NaN and negatives give 0.
std::uint8_t saturating_f32_to_u8(float x) {
    if (!(x > 0.0f)) {
        return 0;
    }
    if (x >= 255.0f) {
        return 255;
    }
    return static_cast<std::uint8_t>(x);
}

// Rust f32::max: a NaN operand is ignored.
float rust_max(float a, float b) {
    if (std::isnan(a)) {
        return b;
    }
    if (std::isnan(b)) {
        return a;
    }
    return a > b ? a : b;
}

// Rust panics (unwrap/expect/index/remainder by zero) are reported as std::logic_error.
[[noreturn]] void panic(const char* message) {
    throw std::logic_error(message);
}

NodeResources& node_for(std::map<std::string, NodeResources>& nodes, const std::string& node_id,
                        const char* message) {
    auto it = nodes.find(node_id);
    if (it == nodes.end()) {
        panic(message);
    }
    return it->second;
}

GpuResources& gpu_at(std::vector<GpuResources>& gpus, std::size_t offset) {
    if (offset >= gpus.size()) {
        panic("called `Option::unwrap()` on a `None` value");
    }
    return gpus[offset];
}

// Float formatting for the Debug-style text of the error messages: shortest decimal that reads back as the
// same f32, always with a fractional part ("4.0"), as Rust's {:?} prints for finite values in this range.
std::string format_float(float value) {
    if (std::isnan(value)) {
        return "NaN";
    }
    if (std::isinf(value)) {
        return value > 0 ? "inf" : "-inf";
    }
    char buf[64];
    for (int precision = 0; precision <= 9; ++precision) {
        std::snprintf(buf, sizeof buf, "%.*e", precision, static_cast<double>(value));
        if (std::strtof(buf, nullptr) == value) {
            break;
        }
    }
    const std::string text(buf);
    const bool negative = text[0] == '-';
    const std::size_t start = negative ? 1 : 0;
    const std::size_t e_pos = text.find('e');
    std::string digits;
    for (std::size_t i = start; i < e_pos; ++i) {
        if (text[i] != '.') {
            digits += text[i];
        }
    }
    const int exponent = std::atoi(text.c_str() + e_pos + 1);
    while (digits.size() > 1 && digits.back() == '0') {
        digits.pop_back();
    }
    std::string out;
    if (exponent >= 0) {
        const std::size_t integer_digits = static_cast<std::size_t>(exponent) + 1;
        std::string integer_part;
        std::string fraction_part;
        if (digits.size() <= integer_digits) {
            integer_part = digits + std::string(integer_digits - digits.size(), '0');
            fraction_part = "0";
        } else {
            integer_part = digits.substr(0, integer_digits);
            fraction_part = digits.substr(integer_digits);
        }
        out = integer_part + "." + fraction_part;
    } else {
        out = "0." + std::string(static_cast<std::size_t>(-exponent - 1), '0') + digits;
    }
    return negative ? "-" + out : out;
}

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

std::string debug_resources(const Resources& resources) {
    return "Resources { cpus: " + format_float(resources.cpus) + ", gpus: " + format_float(resources.gpus) +
           ", is_spmd: " + (resources.is_spmd ? "true" : "false") + " }";
}

std::string debug_pool(const PoolOfResources& pool) {
    return "PoolOfResources { cpus: " + format_float(pool.cpus) + ", gpus: " + format_float(pool.gpus) + " }";
}

// create_bar_chart from resources.rs.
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
    const std::size_t filled = saturating_f32_to_size(ratio * static_cast<float>(width));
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

// Plain ASCII replacement for comfy_table (see resources.h).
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
// Resources / ShapeError
// --------------------

WorkerShape Resources::to_shape(const ClusterResources& cluster_resources) const {
    // Validation
    if (cpus < 0.0f || gpus < 0.0f) {
        throw ShapeError(ShapeError::Kind::NegativeValues, *this);
    }
    if (cpus == 0.0f && gpus == 0.0f) {
        throw ShapeError(ShapeError::Kind::ZeroResources, *this);
    }

    // SPMD
    if (is_spmd) {
        if (gpus < kOneMinusApproxEpsilon || !abs_diff_eq(gpus, std::round(gpus), kApproxEpsilon)) {
            throw ShapeError(ShapeError::Kind::SpmdGpuNotInteger, *this);
        }
        const std::size_t most_common_num_gpus_per_node = cluster_resources.calc_most_common_num_gpus_per_node();
        const std::size_t gpus_per_group = saturating_f32_to_size(std::round(gpus));
        const FixedUtil num_cpus_per_actor = utils::to_fixed_floor_f32(cpus);
        if (gpus_per_group < most_common_num_gpus_per_node) {
            return WorkerShape::make_spmd_smaller_than_node(SpmdSmallerThanNodeResources(
                static_cast<std::uint16_t>(gpus_per_group), num_cpus_per_actor,
                static_cast<std::uint8_t>(most_common_num_gpus_per_node)));
        }
        if (most_common_num_gpus_per_node == 0) {
            panic("attempt to calculate the remainder with a divisor of zero");
        }
        if (gpus_per_group % most_common_num_gpus_per_node == 0) {
            return WorkerShape::make_spmd_node_multiple(SpmdNodeMultiple(
                static_cast<std::uint16_t>(gpus_per_group), num_cpus_per_actor,
                static_cast<std::uint8_t>(most_common_num_gpus_per_node)));
        }
        throw ShapeError(ShapeError::Kind::SpmdGpuNotInteger, *this);
    }

    // CPU stage
    if (cpus > 0.0f && gpus == 0.0f) {
        return WorkerShape::make_cpu_only(CpuOnly(utils::to_fixed_floor_f32(cpus)));
    }

    // Whole numbered GPU
    if (gpus >= kOneMinusApproxEpsilon) {
        if (!abs_diff_eq(gpus, std::round(gpus), kApproxEpsilon)) {
            throw ShapeError(ShapeError::Kind::GpuNotInteger, *this);
        }
        return WorkerShape::make_whole_numbered_gpu(
            WholeNumberedGpu(saturating_f32_to_u8(std::round(gpus)), utils::to_fixed_floor_f32(cpus)));
    }

    // Fractional GPU
    if (!(gpus > 0.0f && gpus < 1.0f)) {
        throw ShapeError(ShapeError::Kind::FractionalGpuNotValid, *this);
    }
    return WorkerShape::make_fractional_gpu(
        FractionalGpu(utils::to_fixed_floor_f32(gpus), utils::to_fixed_floor_f32(cpus)));
}

PoolOfResources Resources::to_pool(const ClusterResources& cluster_resources) const {
    return to_shape(cluster_resources).to_pool();
}

ShapeError::ShapeError(Kind kind, const Resources& resources) : kind_(kind), resources_(resources) {
    const std::string shape = "Invalid shape: " + debug_resources(resources) + ". ";
    switch (kind) {
        case Kind::NegativeValues:
            message_ = shape + "Some values were negative.";
            break;
        case Kind::ZeroResources:
            message_ = shape + "Expected at least one value to be nonzero, but all values were zero.";
            break;
        case Kind::EntireGpuNotInteger:
            message_ = shape +
                       "If entire_gpu is set to True, self.gpus needs to be an integer > 0 (e.g. 1, 2, 3, 3.0).";
            break;
        case Kind::EntireGpuWithCodecs:
            message_ = shape + "If self.entire_gpu is True, nvdecs and nvencs can not be explictly asked for.";
            break;
        case Kind::GpuNotInteger:
            message_ = shape + "If self.gpus is greater than 1, self.gpus needs to be an integer (e.g. 1, 2, 3, 3.0).";
            break;
        case Kind::FractionalGpuNotValid:
            message_ = shape +
                       "If self.gpus is less than 1, is also must be greater than 0. (e.g. 0.5, 0.25, 0.75).";
            break;
        case Kind::SpmdGpuNotInteger:
            message_ = shape +
                       "If self.is_spmd is True, self.gpus needs to be an integer > 0 (e.g. 1, 2, 3, 3.0).";
            break;
    }
}

// --------------------
// WorkerShape
// --------------------

WorkerShape WorkerShape::make_cpu_only(const CpuOnly& config) {
    WorkerShape shape(Kind::CpuOnly);
    shape.cpu_only_ = config;
    return shape;
}

WorkerShape WorkerShape::make_fractional_gpu(const FractionalGpu& config) {
    WorkerShape shape(Kind::FractionalGpu);
    shape.fractional_gpu_ = config;
    return shape;
}

WorkerShape WorkerShape::make_whole_numbered_gpu(const WholeNumberedGpu& config) {
    WorkerShape shape(Kind::WholeNumberedGpu);
    shape.whole_numbered_gpu_ = config;
    return shape;
}

WorkerShape WorkerShape::make_spmd_node_multiple(const SpmdNodeMultiple& config) {
    WorkerShape shape(Kind::SpmdNodeMultiple);
    shape.spmd_node_multiple_ = config;
    return shape;
}

WorkerShape WorkerShape::make_spmd_smaller_than_node(const SpmdSmallerThanNodeResources& config) {
    WorkerShape shape(Kind::SpmdSmallerThanNode);
    shape.spmd_smaller_than_node_ = config;
    return shape;
}

const CpuOnly& WorkerShape::cpu_only() const {
    if (kind_ != Kind::CpuOnly) {
        panic("WorkerShape is not CpuOnly");
    }
    return cpu_only_;
}

const FractionalGpu& WorkerShape::fractional_gpu() const {
    if (kind_ != Kind::FractionalGpu) {
        panic("WorkerShape is not FractionalGpu");
    }
    return fractional_gpu_;
}

const WholeNumberedGpu& WorkerShape::whole_numbered_gpu() const {
    if (kind_ != Kind::WholeNumberedGpu) {
        panic("WorkerShape is not WholeNumberedGpu");
    }
    return whole_numbered_gpu_;
}

const SpmdNodeMultiple& WorkerShape::spmd_node_multiple() const {
    if (kind_ != Kind::SpmdNodeMultiple) {
        panic("WorkerShape is not SpmdNodeMultiple");
    }
    return spmd_node_multiple_;
}

const SpmdSmallerThanNodeResources& WorkerShape::spmd_smaller_than_node() const {
    if (kind_ != Kind::SpmdSmallerThanNode) {
        panic("WorkerShape is not SpmdSmallerThanNode");
    }
    return spmd_smaller_than_node_;
}

PoolOfResources WorkerShape::to_pool() const {
    switch (kind_) {
        case Kind::CpuOnly:
            return PoolOfResources(cpu_only_.num_cpus.to_f32(), 0.0f);
        case Kind::FractionalGpu:
            return PoolOfResources(fractional_gpu_.num_cpus.to_f32(), fractional_gpu_.gpu_fraction.to_f32());
        case Kind::WholeNumberedGpu: {
            const float num_gpus = static_cast<float>(whole_numbered_gpu_.num_gpus);
            return PoolOfResources(whole_numbered_gpu_.num_cpus.to_f32() * num_gpus, num_gpus);
        }
        case Kind::SpmdNodeMultiple: {
            const float actors = static_cast<float>(spmd_node_multiple_.num_gpu_actors_in_group);
            return PoolOfResources(spmd_node_multiple_.num_cpus_per_actor.to_f32() * actors, actors);
        }
        case Kind::SpmdSmallerThanNode: {
            const float actors = static_cast<float>(spmd_smaller_than_node_.num_gpu_actors_in_group);
            return PoolOfResources(spmd_smaller_than_node_.num_cpus_per_actor.to_f32() * actors, actors);
        }
    }
    panic("unreachable WorkerShape kind");
}

bool WorkerShape::is_spmd() const {
    return kind_ == Kind::SpmdNodeMultiple || kind_ == Kind::SpmdSmallerThanNode;
}

std::size_t SpmdNodeMultiple::num_nodes_needed() const {
    if (num_gpus_in_node == 0) {
        panic("attempt to divide by zero");
    }
    return static_cast<std::size_t>(num_gpu_actors_in_group) / static_cast<std::size_t>(num_gpus_in_node);
}

FixedUtil SpmdNodeMultiple::num_cpus_needed_per_node() const {
    // Rust: FixedUtil * u8 (fixed's Mul<Inner>): a wrapping integer multiply of the bit pattern.
    return FixedUtil::from_bits(num_cpus_per_actor.to_bits() * static_cast<std::uint32_t>(num_gpus_in_node));
}

// --------------------
// PoolOfResources
// --------------------

float PoolOfResources::total_num() const {
    return cpus + gpus;
}

PoolOfResources PoolOfResources::multiply_by(float factor) const {
    return PoolOfResources(cpus * factor, gpus * factor);
}

PoolOfResources PoolOfResources::add(const PoolOfResources& other) const {
    return PoolOfResources(cpus + other.cpus, gpus + other.gpus);
}

PoolOfResources PoolOfResources::sub(const PoolOfResources& other) const {
    return PoolOfResources(cpus - other.cpus, gpus - other.gpus);
}

PoolOfResources PoolOfResources::div(const PoolOfResources& other) const {
    return PoolOfResources(other.cpus != 0.0f ? cpus / other.cpus : 0.0f,
                           other.gpus != 0.0f ? gpus / other.gpus : 0.0f);
}

bool PoolOfResources::contains(const PoolOfResources& other) const {
    return cpus >= other.cpus && gpus >= other.gpus;
}

std::map<std::string, float> PoolOfResources::to_dict() const {
    std::map<std::string, float> dict;
    dict["cpu"] = cpus;
    dict["gpu"] = gpus;
    return dict;
}

// --------------------
// AllocationError
// --------------------

AllocationError::AllocationError(Kind kind, std::size_t gpu_index, std::string node, PoolOfResources resources,
                                 PoolOfResources available, std::string message)
    : kind_(kind),
      gpu_index_(gpu_index),
      node_(std::move(node)),
      resources_(resources),
      available_(available),
      message_(std::move(message)) {}

AllocationError AllocationError::gpu_index_out_of_range(std::size_t gpu_index) {
    return AllocationError(Kind::GpuIndexOutOfRange, gpu_index, std::string(), PoolOfResources(),
                           PoolOfResources(),
                           "GPU index " + std::to_string(gpu_index) + " out of range for node resources");
}

AllocationError AllocationError::not_enough_resources(std::string node, PoolOfResources resources,
                                                      PoolOfResources available) {
    std::string message = "Not enough resources on node " + node + ". Requested: " + debug_pool(resources) +
                          ", available: " + debug_pool(available);
    return AllocationError(Kind::NotEnoughResources, 0, std::move(node), resources, available, std::move(message));
}

AllocationError AllocationError::node_not_found(std::string node) {
    std::string message = "Node '" + node + "' not found in cluster resources";
    return AllocationError(Kind::NodeNotFound, 0, std::move(node), PoolOfResources(), PoolOfResources(),
                           std::move(message));
}

// --------------------
// Uuid
// --------------------

Uuid Uuid::new_v4() {
    static thread_local std::mt19937 engine{std::random_device{}()};
    Uuid id;
    for (std::size_t i = 0; i < id.bytes.size(); i += 4) {
        const std::uint32_t word = engine();
        id.bytes[i] = static_cast<std::uint8_t>(word >> 24);
        id.bytes[i + 1] = static_cast<std::uint8_t>(word >> 16);
        id.bytes[i + 2] = static_cast<std::uint8_t>(word >> 8);
        id.bytes[i + 3] = static_cast<std::uint8_t>(word);
    }
    id.bytes[6] = static_cast<std::uint8_t>((id.bytes[6] & 0x0F) | 0x40);  // version 4
    id.bytes[8] = static_cast<std::uint8_t>((id.bytes[8] & 0x3F) | 0x80);  // RFC 4122 variant
    return id;
}

std::string Uuid::to_string() const {
    static const char kHex[] = "0123456789abcdef";
    std::string out;
    for (std::size_t i = 0; i < bytes.size(); ++i) {
        if (i == 4 || i == 6 || i == 8 || i == 10) {
            out += '-';
        }
        out += kHex[bytes[i] >> 4];
        out += kHex[bytes[i] & 0x0F];
    }
    return out;
}

// --------------------
// GpuResources / GpuAllocation / WorkerResources
// --------------------

PoolOfResources GpuResources::used_pool() const {
    return PoolOfResources(0.0f, used_fraction.to_f32());
}

PoolOfResources GpuResources::free_pool() const {
    return PoolOfResources(0.0f, 1.0f - used_fraction.to_f32());
}

PoolOfResources WorkerResources::to_pool() const {
    float gpu_sum = 0.0f;
    for (const auto& gpu : gpus) {
        gpu_sum += gpu.used_fraction.to_f32();
    }
    return PoolOfResources(cpus.to_f32(), gpu_sum);
}

// --------------------
// NodeResources
// --------------------

NodeResources::NodeResources(FixedUtil used, FixedUtil total, std::vector<GpuResources> gpu_list)
    : used_cpus(used), total_cpus(total), gpus(std::move(gpu_list)) {}

NodeResources::NodeResources(FixedUtil used, FixedUtil total, std::vector<GpuResources> gpu_list,
                             std::string node_name)
    : used_cpus(used), total_cpus(total), gpus(std::move(gpu_list)), has_name(true), name(std::move(node_name)) {}

NodeResources NodeResources::make_uniform(std::uint32_t num_cpus, std::uint32_t num_gpus) {
    std::vector<GpuResources> gpus;
    gpus.reserve(num_gpus);
    for (std::uint32_t i = 0; i < num_gpus; ++i) {
        gpus.push_back(GpuResources(static_cast<std::uint8_t>(i), Uuid::new_v4(), FixedUtil::zero()));
    }
    return NodeResources(FixedUtil::zero(), FixedUtil::from_num(num_cpus), std::move(gpus));
}

PoolOfResources NodeResources::used_pool() const {
    PoolOfResources out(used_cpus.to_f32(), 0.0f);
    for (const auto& gpu : gpus) {
        out = out.add(gpu.used_pool());
    }
    return out;
}

PoolOfResources NodeResources::free_pool() const {
    PoolOfResources out(total_cpus.to_f32() - used_cpus.to_f32(), 0.0f);
    for (const auto& gpu : gpus) {
        out = out.add(gpu.free_pool());
    }
    return out;
}

std::size_t NodeResources::num_fully_unallocated_gpus() const {
    std::size_t count = 0;
    for (const auto& gpu : gpus) {
        if (gpu.is_fully_unallocated()) {
            ++count;
        }
    }
    return count;
}

bool NodeResources::all_gpus_fully_unallocated() const {
    return num_fully_unallocated_gpus() == num_gpus();
}

PoolOfResources NodeResources::total_pool() const {
    return PoolOfResources(total_cpus.to_f32(), static_cast<float>(gpus.size()));
}

bool NodeResources::can_allocate(const WorkerResources& resources) const {
    // Check CPUs
    if ((used_cpus + resources.cpus) > total_cpus) {
        return false;
    }

    // Check GPUs
    for (const auto& alloc : resources.gpus) {
        // Ensure GPU index exists
        if (alloc.offset >= gpus.size()) {
            return false;
        }
        const GpuResources& node_gpu = gpus[alloc.offset];
        // Ensure the resulting allocation would not exceed 100%
        if ((node_gpu.used_fraction + alloc.used_fraction) > FixedUtil::one()) {
            return false;
        }
    }

    return true;
}

void NodeResources::allocate(const WorkerResources& resources) {
    // Check CPUs
    if ((used_cpus + resources.cpus) > total_cpus) {
        throw AllocationError::not_enough_resources(name, resources.to_pool(), free_pool());
    }

    // Check GPUs
    for (const auto& gpu : resources.gpus) {
        const GpuResources& node_gpu = gpu_at(gpus, gpu.offset);
        if ((node_gpu.used_fraction + gpu.used_fraction) > FixedUtil::one()) {
            throw AllocationError::not_enough_resources(name, resources.to_pool(), free_pool());
        }
    }

    used_cpus = used_cpus + resources.cpus;
    for (const auto& gpu : resources.gpus) {
        GpuResources& node_gpu = gpu_at(gpus, gpu.offset);
        node_gpu.used_fraction = node_gpu.used_fraction + gpu.used_fraction;
    }
}

void NodeResources::release_allocation(const WorkerResources& resources) {
    used_cpus = used_cpus - resources.cpus;
    for (const auto& gpu : resources.gpus) {
        GpuResources& node_gpu = gpu_at(gpus, gpu.offset);
        node_gpu.used_fraction = node_gpu.used_fraction - gpu.used_fraction;
    }
}

// --------------------
// ClusterResources
// --------------------

ClusterResources ClusterResources::make_uniform(const NodeResources& node_resources,
                                                const std::vector<std::string>& node_ids) {
    ClusterResources cluster;
    for (const auto& node_id : node_ids) {
        cluster.nodes[node_id] = node_resources;
    }
    return cluster;
}

void ClusterResources::allocate_multiple(const std::vector<WorkerResources>& workers) {
    std::vector<WorkerResources> allocated_workers;

    for (const auto& worker : workers) {
        NodeResources& node = node_for(nodes, worker.node, "node exists");
        try {
            node.allocate(worker);
        } catch (const AllocationError&) {
            // Rollback successful allocations
            for (const auto& allocated_worker : allocated_workers) {
                node_for(nodes, allocated_worker.node, "node exists").release_allocation(allocated_worker);
            }
            throw;
        }
        allocated_workers.push_back(worker);
    }
}

void ClusterResources::release_allocations(const std::vector<WorkerResources>& resources) {
    std::vector<WorkerResources> released_resources;

    for (const auto& resource : resources) {
        try {
            release_allocation(resource);
        } catch (const AllocationError&) {
            // Rollback successful releases by re-allocating them
            for (const auto& released_resource : released_resources) {
                NodeResources& node = node_for(nodes, released_resource.node, "node exists");
                try {
                    node.allocate(released_resource);
                } catch (const AllocationError& rollback_error) {
                    // If rollback fails, log it but continue with the original error
                    std::cerr << "Warning: Failed to rollback resource release: " << rollback_error.what() << '\n';
                }
            }
            throw;
        }
        released_resources.push_back(resource);
    }
}

void ClusterResources::allocate(const WorkerResources& worker) {
    node_for(nodes, worker.node, "called `Option::unwrap()` on a `None` value").allocate(worker);
}

void ClusterResources::release_allocation(const WorkerResources& resources) {
    node_for(nodes, resources.node, "node exists").release_allocation(resources);
}

std::size_t ClusterResources::calc_most_common_num_gpus_per_node() const {
    // gpu count -> number of nodes with that count (nodes without GPUs are not counted)
    std::map<std::size_t, std::size_t> num_gpus_per_node;
    for (const auto& entry : nodes) {
        if (!entry.second.gpus.empty()) {
            ++num_gpus_per_node[entry.second.gpus.size()];
        }
    }
    if (num_gpus_per_node.empty()) {
        return 0;
    }
    // max_by_key keeps the last maximum; iterating in ascending order, ties go to the larger GPU count.
    std::size_t most_common = 0;
    std::size_t best_count = 0;
    for (const auto& entry : num_gpus_per_node) {
        if (entry.second >= best_count) {
            best_count = entry.second;
            most_common = entry.first;
        }
    }
    return most_common;
}

std::size_t ClusterResources::num_used_gpus() const {
    std::size_t out = 0;
    for (const auto& entry : nodes) {
        out += entry.second.gpus.size();
    }
    return out;
}

float ClusterResources::num_used_cpus() const {
    float out = 0.0f;
    for (const auto& entry : nodes) {
        out += entry.second.used_cpus.to_f32();
    }
    return out;
}

float ClusterResources::num_total_cpus() const {
    float out = 0.0f;
    for (const auto& entry : nodes) {
        out += entry.second.total_cpus.to_f32();
    }
    return out;
}

std::size_t ClusterResources::num_total_gpus() const {
    std::size_t out = 0;
    for (const auto& entry : nodes) {
        out += entry.second.gpus.size();
    }
    return out;
}

PoolOfResources ClusterResources::used_pool() const {
    PoolOfResources out;
    for (const auto& entry : nodes) {
        out = out.add(entry.second.used_pool());
    }
    return out;
}

PoolOfResources ClusterResources::free_pool() const {
    PoolOfResources out;
    for (const auto& entry : nodes) {
        out = out.add(entry.second.free_pool());
    }
    return out;
}

PoolOfResources ClusterResources::total_pool() const {
    PoolOfResources out;
    for (const auto& entry : nodes) {
        out = out.add(entry.second.total_pool());
    }
    return out;
}

std::string ClusterResources::make_detailed_utilization_table() const {
    const std::vector<std::string> header = {"Component", "Used", "Free", "Total", "Utilization"};
    std::vector<std::vector<std::string>> rows;

    // Cluster totals
    const PoolOfResources used_cluster = used_pool();
    const PoolOfResources free_cluster = free_pool();
    const float total_cpus = num_total_cpus();
    const float total_gpus = static_cast<float>(num_total_gpus());

    const std::string cpu_bar = create_bar_chart(used_cluster.cpus, total_cpus, 20);
    const std::string gpu_bar = create_bar_chart(used_cluster.gpus, total_gpus, 20);

    rows.push_back({"Cluster CPUs", format_fixed2(used_cluster.cpus), format_fixed2(free_cluster.cpus),
                    format_fixed2(total_cpus), cpu_bar});
    rows.push_back({"Cluster GPUs", format_fixed2(used_cluster.gpus), format_fixed2(free_cluster.gpus),
                    format_fixed2(total_gpus), gpu_bar});

    // Per-node breakdown (std::map is sorted by node id, as the Rust code sorts)
    for (const auto& entry : nodes) {
        const std::string& node_id = entry.first;
        const NodeResources& node = entry.second;
        const float used_cpus_f = node.used_cpus.to_f32();
        const float total_cpus_f = node.total_cpus.to_f32();
        const float free_cpus = rust_max(total_cpus_f - used_cpus_f, 0.0f);
        const std::string node_cpu_bar = create_bar_chart(used_cpus_f, total_cpus_f, 20);

        const std::string label = (node.has_name && !node.name.empty())
                                      ? "Node " + node_id + " (" + node.name + ") CPUs"
                                      : "Node " + node_id + " CPUs";
        rows.push_back({label, format_fixed2(used_cpus_f), format_fixed2(free_cpus), format_fixed2(total_cpus_f),
                        node_cpu_bar});

        for (const auto& gpu : node.gpus) {
            const float used = gpu.used_fraction.to_f32();
            const float free = rust_max(1.0f - used, 0.0f);
            const std::string bar = create_bar_chart(used, 1.0f, 20);
            rows.push_back({"  GPU " + std::to_string(static_cast<unsigned>(gpu.index)), format_fixed2(used),
                            format_fixed2(free), "1.00", bar});
        }
    }

    return render_table(header, rows);
}

// --------------------
// WorkerGroup
// --------------------

WorkerGroup WorkerGroup::from_worker(const Worker& worker) {
    WorkerGroup group;
    group.id = worker.id;
    group.stage_name = worker.stage_name;
    group.allocations.push_back(worker.allocation);
    return group;
}

std::vector<WorkerResources> WorkerGroup::split_allocation_per_gpu() const {
    std::vector<WorkerResources> out;
    for (const auto& allocation : allocations) {
        for (const auto& gpu : allocation.gpus) {
            out.push_back(WorkerResources(allocation.node,
                                          allocation.cpus / FixedUtil::from_num(allocation.gpus.size()),
                                          std::vector<GpuAllocation>{gpu}));
        }
    }
    return out;
}

}  // namespace scheduling
}  // namespace cosmos_xenna
}  // namespace curator
