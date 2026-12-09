// Port of cosmos-xenna v0.2.0 src/pipelines/private/scheduling/naiive_worker_allocation.rs (the part before its
// #[cfg(test)] module). Scope, error model and the solver are documented in naiive_worker_allocation.h.

#include "curator/third_party/cosmos_xenna/scheduling/naiive_worker_allocation.h"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <limits>
#include <stdexcept>
#include <utility>
#include <vector>

namespace curator {
namespace cosmos_xenna {
namespace scheduling {

namespace {

// Rust constants and literals of the algorithm (see solve_allocation_with_no_manual_stages).
constexpr double kNumericEpsilon = 1e-6;     // added to the right-hand side of the resource constraints
constexpr double kSlackPenaltyCoeff = 0.001;  // objective: z - 0.001 * sum(s_i)

// Solver tolerances (the Rust solver has its own, not reproduced; see the header).
constexpr double kSimplexEps = 1e-9;       // pivot element tolerance (absolute), and reduced cost tolerance per unit of
                                           // the largest objective coefficient
constexpr double kPrimalRelEps = 1e-12;    // feasibility and ratio tolerance, relative to the largest right-hand side
constexpr double kIntegralityTol = 1e-6;   // an x value this close to an integer counts as integral
constexpr double kPruneTol = 1e-9;         // a node whose LP bound is not above the incumbent is pruned
constexpr std::size_t kMaxBranchNodes = 100000;  // branch-and-bound node limit (failure = NoFeasibleSolution)
// good_lp's microlp backend gives each integer variable the bounds (min, max) with max converted by `as i32`;
// the Rust code leaves max unbounded (f64::INFINITY), which saturates to i32::MAX. Same bound here.
constexpr double kIntegerUpperBound = 2147483647.0;

// Rust panics (assert_eq!, expect) are std::logic_error (see resources.cc).
[[noreturn]] void panic(const char* message) { throw std::logic_error(message); }

// Rust f64::min: when one operand is NaN, the other one is returned.
double rust_f64_min(double a, double b) {
    if (std::isnan(a)) {
        return b;
    }
    if (std::isnan(b)) {
        return a;
    }
    return a < b ? a : b;
}

// Rust format!("{:.N}", x) for f64. Rust prints NaN as "NaN" and infinities as "inf" / "-inf".
std::string format_fixed(double value, int precision) {
    if (std::isnan(value)) {
        return "NaN";
    }
    if (std::isinf(value)) {
        return value > 0 ? "inf" : "-inf";
    }
    char buf[512];
    std::snprintf(buf, sizeof buf, "%.*f", precision, value);
    return std::string(buf);
}

// Rust AllocationProblemStage::validate (private in Rust). Checks in the Rust order.
void validate_stage(const AllocationProblemStage& stage) {
    // Processing speed must be positive - zero or negative speed is meaningless
    if (stage.batches_per_second_per_worker <= 0.0) {
        throw NaiiveAllocationError::invalid_stage(stage.name, "batches_per_second_per_worker must be positive");
    }
    // Return count must be positive - stages must produce some output
    if (stage.num_returns_per_batch <= 0.0) {
        throw NaiiveAllocationError::invalid_stage(stage.name, "num_returns_per_batch must be positive");
    }
    // Batch size must be positive - cannot process zero items per batch
    if (stage.stage_batch_size == 0) {
        throw NaiiveAllocationError::invalid_stage(stage.name, "stage_batch_size must be positive");
    }
}

// ----------------------------
// Dense simplex (replaces the LP part of microlp)
// ----------------------------

// Maximizes c.x subject to A x <= b, x >= 0. Dense tableau with a phase-1 start for negative right-hand sides
// (the same tableau layout as the common "LPSolver" two-phase method). Entering and leaving variables follow
// Bland's rule (smallest variable index), so the method terminates on degenerate problems.
class SimplexLp {
public:
    enum class Status { Optimal, Infeasible, Unbounded };

    SimplexLp(const std::vector<std::vector<double>>& a, const std::vector<double>& b, const std::vector<double>& c)
        : m_(static_cast<int>(b.size())),
          n_(static_cast<int>(c.size())),
          basis_(static_cast<std::size_t>(m_)),
          nonbasis_(static_cast<std::size_t>(n_) + 1),
          d_(static_cast<std::size_t>(m_) + 2, std::vector<double>(static_cast<std::size_t>(n_) + 2, 0.0)) {
        if (m_ == 0) {
            panic("SimplexLp: at least one constraint is required");
        }
        for (int i = 0; i < m_; ++i) {
            for (int j = 0; j < n_; ++j) {
                d_[i][j] = a[i][j];
            }
        }
        for (int i = 0; i < m_; ++i) {
            basis_[i] = n_ + i;
            d_[i][n_] = -1;
            d_[i][n_ + 1] = b[i];
        }
        for (int j = 0; j < n_; ++j) {
            nonbasis_[j] = j;
            d_[m_][j] = -c[j];
        }
        nonbasis_[n_] = -1;  // artificial variable of phase 1
        d_[m_ + 1][n_] = 1;

        double max_b = 1.0;
        for (double value : b) {
            max_b = std::max(max_b, std::fabs(value));
        }
        double max_c = 1.0;
        for (double value : c) {
            max_c = std::max(max_c, std::fabs(value));
        }
        primal_eps_ = kPrimalRelEps * max_b;
        dual_eps_ = kSimplexEps * max_c;
    }

    // On Optimal, x holds the variable values and value the objective.
    Status solve(std::vector<double>& x, double& value) {
        int r = 0;
        for (int i = 1; i < m_; ++i) {
            if (d_[i][n_ + 1] < d_[r][n_ + 1]) {
                r = i;
            }
        }
        if (d_[r][n_ + 1] < -primal_eps_) {
            pivot(r, n_);
            if (!run(1) || d_[m_ + 1][n_ + 1] < -primal_eps_) {
                return Status::Infeasible;
            }
            // Drive the artificial variable out of the basis if it is still there (at value 0).
            for (int i = 0; i < m_; ++i) {
                if (basis_[i] == -1) {
                    int s = 0;
                    for (int j = 1; j <= n_; ++j) {
                        if (d_[i][j] < d_[i][s] || (d_[i][j] == d_[i][s] && nonbasis_[j] < nonbasis_[s])) {
                            s = j;
                        }
                    }
                    pivot(i, s);
                }
            }
        }
        if (!run(2)) {
            return Status::Unbounded;
        }
        x.assign(static_cast<std::size_t>(n_), 0.0);
        for (int i = 0; i < m_; ++i) {
            if (basis_[i] < n_) {
                x[basis_[i]] = d_[i][n_ + 1];
            }
        }
        value = d_[m_][n_ + 1];
        return Status::Optimal;
    }

private:
    void pivot(int r, int s) {
        const double inv = 1.0 / d_[r][s];
        for (int i = 0; i < m_ + 2; ++i) {
            if (i == r) {
                continue;
            }
            for (int j = 0; j < n_ + 2; ++j) {
                if (j != s) {
                    d_[i][j] -= d_[r][j] * d_[i][s] * inv;
                }
            }
        }
        for (int j = 0; j < n_ + 2; ++j) {
            if (j != s) {
                d_[r][j] *= inv;
            }
        }
        for (int i = 0; i < m_ + 2; ++i) {
            if (i != r) {
                d_[i][s] *= -inv;
            }
        }
        d_[r][s] = inv;
        std::swap(basis_[r], nonbasis_[s]);
    }

    // Returns false when the objective is unbounded in the current phase.
    bool run(int phase) {
        const int obj = phase == 1 ? m_ + 1 : m_;
        while (true) {
            // Entering column: negative reduced cost, smallest variable index (Bland).
            int s = -1;
            for (int j = 0; j <= n_; ++j) {
                if (phase == 2 && nonbasis_[j] == -1) {
                    continue;
                }
                if (d_[obj][j] < -dual_eps_ && (s == -1 || nonbasis_[j] < nonbasis_[s])) {
                    s = j;
                }
            }
            if (s == -1) {
                return true;
            }
            // Leaving row: minimum ratio, ties broken by smallest basic variable index (Bland).
            int r = -1;
            for (int i = 0; i < m_; ++i) {
                if (d_[i][s] <= kSimplexEps) {
                    continue;
                }
                if (r == -1) {
                    r = i;
                    continue;
                }
                const double ratio_i = d_[i][n_ + 1] / d_[i][s];
                const double ratio_r = d_[r][n_ + 1] / d_[r][s];
                // Relative tie tolerance: ratios near 1e10 (large worker bounds) differ by rounding alone.
                const double tie = kPrimalRelEps * std::max(1.0, std::max(std::fabs(ratio_i), std::fabs(ratio_r)));
                if (ratio_i < ratio_r - tie || (std::fabs(ratio_i - ratio_r) <= tie && basis_[i] < basis_[r])) {
                    r = i;
                }
            }
            if (r == -1) {
                return false;
            }
            pivot(r, s);
        }
    }

    int m_;
    int n_;
    std::vector<int> basis_;     // basic variable of each row; -1 is the phase-1 artificial variable
    std::vector<int> nonbasis_;  // nonbasic variable of each column
    std::vector<std::vector<double>> d_;  // tableau: m + 2 rows (constraints, objective, phase-1 objective)
    double primal_eps_ = 0.0;  // feasibility tolerance (scaled by the largest right-hand side)
    double dual_eps_ = 0.0;    // reduced cost tolerance (scaled by the largest objective coefficient)
};

// ----------------------------
// Branch and bound (replaces the MILP part of microlp)
// ----------------------------

// A linear constraint coeffs . x <= rhs.
struct LeRow {
    std::vector<double> coeffs;
    double rhs = 0.0;
};

enum class MilpStatus { Optimal, Infeasible, Unbounded, NodeLimit };

struct MilpResult {
    MilpStatus status = MilpStatus::Infeasible;
    std::vector<double> x;
    double value = 0.0;
};

// Maximizes objective . x subject to rows, x >= 0, and x[v] integer for every v in integer_vars.
// Depth-first branch and bound on the first fractional integer variable (lowest index); the first integer
// point with the best objective is kept, so a tie is resolved by exploration order.
MilpResult solve_milp(const std::vector<LeRow>& rows, const std::vector<double>& objective,
                      const std::vector<std::size_t>& integer_vars) {
    const std::size_t nv = objective.size();
    const double inf = std::numeric_limits<double>::infinity();

    // Per-variable bounds of a node; -inf / +inf mean "no bound".
    struct Node {
        std::vector<double> lo;
        std::vector<double> hi;
    };

    Node root{std::vector<double>(nv, -inf), std::vector<double>(nv, inf)};
    for (std::size_t v : integer_vars) {
        root.hi[v] = kIntegerUpperBound;
    }
    std::vector<Node> stack;
    stack.push_back(root);

    MilpResult best;
    bool found = false;
    std::size_t nodes = 0;

    while (!stack.empty()) {
        Node node = std::move(stack.back());
        stack.pop_back();
        if (++nodes > kMaxBranchNodes) {
            MilpResult limit;
            limit.status = MilpStatus::NodeLimit;
            return limit;
        }

        std::vector<std::vector<double>> a;
        std::vector<double> b;
        for (const LeRow& row : rows) {
            a.push_back(row.coeffs);
            b.push_back(row.rhs);
        }
        for (std::size_t v = 0; v < nv; ++v) {
            if (std::isfinite(node.hi[v])) {
                std::vector<double> e(nv, 0.0);
                e[v] = 1.0;
                a.push_back(e);
                b.push_back(node.hi[v]);
            }
            if (std::isfinite(node.lo[v])) {
                std::vector<double> e(nv, 0.0);
                e[v] = -1.0;
                a.push_back(e);
                b.push_back(-node.lo[v]);
            }
        }

        SimplexLp lp(a, b, objective);
        std::vector<double> x;
        double value = 0.0;
        const SimplexLp::Status status = lp.solve(x, value);
        if (status == SimplexLp::Status::Infeasible) {
            continue;
        }
        if (status == SimplexLp::Status::Unbounded) {
            // A bounded sub-problem cannot be unbounded when the root is bounded, so the root is unbounded.
            MilpResult unbounded;
            unbounded.status = MilpStatus::Unbounded;
            return unbounded;
        }
        if (found && value <= best.value + kPruneTol) {
            continue;
        }

        std::size_t branch_var = nv;
        for (std::size_t v : integer_vars) {
            if (std::fabs(x[v] - std::round(x[v])) > kIntegralityTol) {
                branch_var = v;
                break;
            }
        }
        if (branch_var == nv) {
            best.status = MilpStatus::Optimal;
            best.x = x;
            best.value = value;
            found = true;
            continue;
        }

        const double floor_value = std::floor(x[branch_var]);
        Node down = node;
        down.hi[branch_var] = std::min(node.hi[branch_var], floor_value);
        Node up = node;
        up.lo[branch_var] = std::max(node.lo[branch_var], floor_value + 1.0);
        stack.push_back(up);
        stack.push_back(down);  // explored first
    }

    if (!found) {
        best.status = MilpStatus::Infeasible;
        best.x.clear();
        best.value = 0.0;
    }
    return best;
}

// ----------------------------
// Internals
// ----------------------------

// Solve the worker allocation problem for automatically scaled stages (no manual stages in `problem`).
//
// The variables and constraints are those of the Rust code, with the same arithmetic:
//   variables: z (>= 0), x_i (integer, >= 1), t_i (>= 0), s_i (>= 0)
//   maximize   z - 0.001 * sum(s_i)
//   subject to t_i >= z;  t_i == x_i * (samples_per_sample_i * bps_i * batch_i);  t_i == z + s_i;
//              sum(x_i * cpus_i) <= cluster_cpus + 1e-6;  sum(x_i * gpus_i) <= cluster_gpus + 1e-6.
AllocationResult solve_allocation_with_no_manual_stages(const AllocationProblem& problem,
                                                        const std::vector<double>& input_samples_per_sample) {
    if (problem.stages.size() != input_samples_per_sample.size()) {
        panic("assertion `left == right` failed");
    }
    const std::size_t n = problem.stages.size();

    // Variable layout: z, x_0..x_{n-1}, t_0..t_{n-1}, s_0..s_{n-1}.
    const std::size_t nv = 1 + 3 * n;
    const std::size_t z_var = 0;
    auto x_var = [](std::size_t i) { return 1 + i; };
    auto t_var = [n](std::size_t i) { return 1 + n + i; };
    auto s_var = [n](std::size_t i) { return 1 + 2 * n + i; };

    auto new_row = [nv]() {
        LeRow row;
        row.coeffs.assign(nv, 0.0);
        row.rhs = 0.0;
        return row;
    };

    std::vector<LeRow> rows;
    std::vector<std::size_t> integer_vars;

    for (std::size_t i = 0; i < n; ++i) {
        const AllocationProblemStage& stage = problem.stages[i];
        integer_vars.push_back(x_var(i));

        // t_i >= z, written as z - t_i <= 0.
        LeRow lower = new_row();
        lower.coeffs[z_var] = 1.0;
        lower.coeffs[t_var(i)] = -1.0;
        rows.push_back(lower);

        // t_i == x_i * coeff, coeff evaluated left to right as in Rust. Two inequalities.
        const double coeff = input_samples_per_sample[i] * stage.batches_per_second_per_worker *
                             static_cast<double>(stage.stage_batch_size);
        LeRow def_le = new_row();
        def_le.coeffs[t_var(i)] = 1.0;
        def_le.coeffs[x_var(i)] = -coeff;
        rows.push_back(def_le);
        LeRow def_ge = new_row();
        def_ge.coeffs[t_var(i)] = -1.0;
        def_ge.coeffs[x_var(i)] = coeff;
        rows.push_back(def_ge);

        // t_i == z + s_i. Two inequalities.
        LeRow slack_le = new_row();
        slack_le.coeffs[t_var(i)] = 1.0;
        slack_le.coeffs[z_var] = -1.0;
        slack_le.coeffs[s_var(i)] = -1.0;
        rows.push_back(slack_le);
        LeRow slack_ge = new_row();
        slack_ge.coeffs[t_var(i)] = -1.0;
        slack_ge.coeffs[z_var] = 1.0;
        slack_ge.coeffs[s_var(i)] = 1.0;
        rows.push_back(slack_ge);

        // x_i >= 1, written as -x_i <= -1.
        LeRow minimum = new_row();
        minimum.coeffs[x_var(i)] = -1.0;
        minimum.rhs = -1.0;
        rows.push_back(minimum);
    }

    // Resource constraints: sum over stages of x_i * per-worker amount <= cluster amount + epsilon.
    LeRow cpu_row = new_row();
    LeRow gpu_row = new_row();
    for (std::size_t i = 0; i < n; ++i) {
        cpu_row.coeffs[x_var(i)] = static_cast<double>(problem.stages[i].resources_per_worker.cpus);
        gpu_row.coeffs[x_var(i)] = static_cast<double>(problem.stages[i].resources_per_worker.gpus);
    }
    cpu_row.rhs = static_cast<double>(problem.cluster_resources.cpus) + kNumericEpsilon;
    gpu_row.rhs = static_cast<double>(problem.cluster_resources.gpus) + kNumericEpsilon;
    rows.push_back(cpu_row);
    rows.push_back(gpu_row);

    // Objective: z - 0.001 * sum(s_i).
    std::vector<double> objective(nv, 0.0);
    objective[z_var] = 1.0;
    for (std::size_t i = 0; i < n; ++i) {
        objective[s_var(i)] = -kSlackPenaltyCoeff;
    }

    const MilpResult solution = solve_milp(rows, objective, integer_vars);
    if (solution.status != MilpStatus::Optimal) {
        // Rust: model.solve().map_err(|_| NoFeasibleSolution) for every solver error.
        throw NaiiveAllocationError::no_feasible_solution();
    }

    AllocationResult result;
    result.cluster_resources = problem.cluster_resources;
    result.stages.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        // Rust: xi_val.round() as usize (round half away from zero; a negative or NaN value saturates to 0).
        const double rounded = std::round(solution.x[x_var(i)]);
        const std::size_t num_workers = rounded > 0.0 ? static_cast<std::size_t>(rounded) : 0;
        result.stages.push_back(AllocationResultStage(problem.stages[i], num_workers, input_samples_per_sample[i]));
    }
    // Rust: solution.value(z), the value of z itself (not the objective).
    result.throughput = solution.x[z_var];
    return result;
}

// Renders rows as an ASCII table. Border style follows the other ports (see data_structures.cc): "+---+" for
// the outer rules, "+===+" under the header, "|---+---|" between rows. Cells are left-aligned with one space of
// padding. Widths count bytes.
std::string render_ascii_table(const std::vector<std::string>& headers,
                               const std::vector<std::vector<std::string>>& rows) {
    std::vector<std::size_t> widths(headers.size());
    for (std::size_t c = 0; c < headers.size(); ++c) {
        widths[c] = headers[c].size();
    }
    for (const auto& row : rows) {
        for (std::size_t c = 0; c < row.size(); ++c) {
            if (row[c].size() > widths[c]) {
                widths[c] = row[c].size();
            }
        }
    }

    auto outer_rule = [&widths](char fill) {
        std::string line = "+";
        for (std::size_t w : widths) {
            line += std::string(w + 2, fill) + "+";
        }
        return line;
    };
    auto inner_rule = [&widths]() {
        std::string line = "|";
        for (std::size_t c = 0; c < widths.size(); ++c) {
            line += std::string(widths[c] + 2, '-') + (c + 1 == widths.size() ? "|" : "+");
        }
        return line;
    };
    auto cells_line = [&widths](const std::vector<std::string>& cells) {
        std::string line = "|";
        for (std::size_t c = 0; c < widths.size(); ++c) {
            const std::string& text = c < cells.size() ? cells[c] : std::string();
            line += " " + text + std::string(widths[c] - text.size() + 1, ' ') + "|";
        }
        return line;
    };

    std::string out = outer_rule('-') + "\n" + cells_line(headers) + "\n" + outer_rule('=') + "\n";
    for (std::size_t r = 0; r < rows.size(); ++r) {
        out += cells_line(rows[r]) + "\n";
        if (r + 1 < rows.size()) {
            out += inner_rule() + "\n";
        }
    }
    out += outer_rule('-');
    return out;
}

}  // namespace

// ----------------------------
// NaiiveAllocationError
// ----------------------------

NaiiveAllocationError::NaiiveAllocationError(Kind kind, std::string stage, std::string reason, std::string message)
    : kind_(kind), stage_(std::move(stage)), reason_(std::move(reason)), message_(std::move(message)) {}

NaiiveAllocationError NaiiveAllocationError::no_feasible_solution() {
    return NaiiveAllocationError(Kind::NoFeasibleSolution, std::string(), std::string(),
                                 "No feasible solution found for the given problem");
}

NaiiveAllocationError NaiiveAllocationError::invalid_stage(std::string stage, std::string reason) {
    std::string message = "Invalid stage configuration for stage '" + stage + "': " + reason;
    return NaiiveAllocationError(Kind::InvalidStage, std::move(stage), std::move(reason), std::move(message));
}

// ----------------------------
// AllocationResultStage / AllocationResult
// ----------------------------

double AllocationResultStage::throughput_per_worker() const {
    return problem.batches_per_second_per_worker * problem.num_returns_per_batch;
}

double AllocationResultStage::total_throughput() const {
    return throughput_per_worker() * static_cast<double>(num_workers);
}

PoolOfResources AllocationResultStage::total_resource_usage() const {
    return problem.resources_per_worker.multiply_by(static_cast<float>(num_workers));
}

std::string AllocationResult::to_debug_str() const {
    const std::vector<std::string> headers = {
        "Stage",
        "Thpt/worker",
        "Input samples/sample",
        "Input samples thpt/worker",
        "Avg returns/batch",
        "Batch size",
        "Manual",
        "Workers",
        "Throughput",
        "Input samples thpt",
        "CPUs",
        "GPUs",
    };

    std::vector<std::vector<std::string>> rows;
    for (const AllocationResultStage& s : stages) {
        const PoolOfResources r = s.total_resource_usage();
        const double thpt_worker = s.problem.batches_per_second_per_worker;
        const double in_samples_per_sample = s.input_samples_per_sample;
        rows.push_back({
            s.name(),
            format_fixed(thpt_worker, 6),
            format_fixed(in_samples_per_sample, 6),
            format_fixed(thpt_worker * in_samples_per_sample, 6),
            format_fixed(s.problem.num_returns_per_batch, 6),
            std::to_string(s.problem.stage_batch_size),
            s.problem.was_manually_specified() ? "true" : "false",
            std::to_string(s.num_workers),
            format_fixed(s.total_throughput(), 6),
            format_fixed(s.total_throughput() * in_samples_per_sample, 6),
            format_fixed(static_cast<double>(r.cpus), 3),
            format_fixed(static_cast<double>(r.gpus), 3),
        });
    }

    return "Allocation Result (Throughput: " + format_fixed(throughput, 3) + "):\n" +
           render_ascii_table(headers, rows);
}

// ----------------------------
// Public API
// ----------------------------

AllocationResult solve_allocation(const AllocationProblem& problem) {
    // Validate all stage parameters before proceeding with optimization
    for (const AllocationProblemStage& s : problem.stages) {
        validate_stage(s);
    }

    // Normalization factors for inter-stage sample flow, computed over all stages (manual ones included).
    std::vector<std::uint32_t> batch_sizes;
    std::vector<double> returns;
    batch_sizes.reserve(problem.stages.size());
    returns.reserve(problem.stages.size());
    for (const AllocationProblemStage& s : problem.stages) {
        batch_sizes.push_back(s.stage_batch_size);
        returns.push_back(s.num_returns_per_batch);
    }
    const std::vector<double> input_samples_per_sample = calculate_input_samples_per_sample(batch_sizes, returns);

    // Separate stages into manual (worker count fixed) and auto (worker count optimized).
    AllocationProblem auto_problem;
    std::vector<double> auto_samples_per_sample;
    std::vector<const AllocationProblemStage*> manual_stages;
    for (std::size_t i = 0; i < problem.stages.size(); ++i) {
        const AllocationProblemStage& s = problem.stages[i];
        if (s.has_requested_num_workers) {
            manual_stages.push_back(&s);
        } else {
            auto_problem.stages.push_back(s);
            auto_samples_per_sample.push_back(input_samples_per_sample[i]);
        }
    }

    // Resources reserved by the manual stages (f32 arithmetic, as in Rust).
    PoolOfResources manual_resources_used(0.0f, 0.0f);
    for (const AllocationProblemStage* s : manual_stages) {
        const float n = static_cast<float>(s->requested_num_workers);
        manual_resources_used = manual_resources_used.add(s->resources_per_worker.multiply_by(n));
    }
    if (!problem.cluster_resources.contains(manual_resources_used)) {
        throw NaiiveAllocationError::no_feasible_solution();
    }

    const PoolOfResources remaining_resources = problem.cluster_resources.sub(manual_resources_used);

    AllocationResult auto_result;
    if (!auto_problem.stages.empty()) {
        auto_problem.cluster_resources = remaining_resources;
        auto_result = solve_allocation_with_no_manual_stages(auto_problem, auto_samples_per_sample);
    } else {
        auto_result.cluster_resources = remaining_resources;
        auto_result.throughput = 0.0;
    }

    // Combine manual and auto results, preserving the original stage order.
    AllocationResult out;
    out.stages.reserve(problem.stages.size());
    std::size_t auto_idx = 0;
    for (std::size_t i = 0; i < problem.stages.size(); ++i) {
        const AllocationProblemStage& s = problem.stages[i];
        std::size_t num_workers = 0;
        if (s.has_requested_num_workers) {
            num_workers = s.requested_num_workers;
        } else {
            num_workers = auto_result.stages[auto_idx].num_workers;
            ++auto_idx;
        }
        out.stages.push_back(AllocationResultStage(s, num_workers, input_samples_per_sample[i]));
    }

    // Pipeline throughput: the minimum over all stages (Rust fold with f64::min, starting from +inf).
    double actual_throughput = std::numeric_limits<double>::infinity();
    for (const AllocationResultStage& s : out.stages) {
        actual_throughput = rust_f64_min(actual_throughput, s.total_throughput());
    }

    out.cluster_resources = problem.cluster_resources;
    out.throughput = actual_throughput;
    return out;
}

std::vector<double> calculate_input_samples_per_sample(const std::vector<std::uint32_t>& batch_sizes,
                                                       const std::vector<double>& num_returns_per_batch) {
    if (batch_sizes.size() != num_returns_per_batch.size()) {
        panic("assertion `left == right` failed");
    }
    std::vector<double> out(batch_sizes.size(), 0.0);

    // Empty pipeline: nothing to compute.
    if (out.empty()) {
        return out;
    }

    // First stage: by definition, 1 first-stage sample per first-stage sample.
    out[0] = 1.0;

    // Each later stage: the previous factor times batch_size / num_returns of the previous stage.
    for (std::size_t i = 1; i < batch_sizes.size(); ++i) {
        out[i] = out[i - 1] * (static_cast<double>(batch_sizes[i - 1]) / num_returns_per_batch[i - 1]);
    }
    return out;
}

// ----------------------------
// AllocationProblemStage
// ----------------------------
// (validate is the free function validate_stage above, because it is private in Rust.)

}  // namespace scheduling
}  // namespace cosmos_xenna
}  // namespace curator
