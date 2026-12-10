#ifndef CURATOR_RAY_API_CLUSTER_CPUS_H
#define CURATOR_RAY_API_CLUSTER_CPUS_H

// The CPU and GPU counts of the Ray cluster, read from the dashboard: the C++ Ray API has no resource query, so the
// driver asks the dashboard's node summary (GET /nodes?view=summary). The CPUs are the sum of
// raylet.resourcesTotal.CPU over the nodes whose raylet.state is ALIVE, and the GPUs the same sum of
// raylet.resourcesTotal.GPU (0 when no node has GPUs). The request carries
// "x-ray-authorization: Bearer <token>" when a token is found, looked up as Ray does: RAY_AUTH_TOKEN, then the
// file named by RAY_AUTH_TOKEN_PATH, then ~/.ray/auth_token.

#include <cstddef>
#include <string>

namespace curator {

struct ClusterCpus {
    double cpus = 0.0;
    // The GPUs of the live nodes (raylet.resourcesTotal.GPU).
    double gpus = 0.0;
    std::size_t live_nodes = 0;
    // The dashboard the value was read from, as http://host:port.
    std::string dashboard;
};

// Dashboard URL derived from a GCS address: http://<host of address>:8265. Accepts host:port and
// ray://host:port (IPv6 in brackets). An empty address or "auto" is rejected, since the address must be literal.
std::string dashboard_url_for_address(const std::string& ray_address);

// Reads the cluster CPUs from the dashboard at `dashboard_url` (http://host[:port]). Throws std::runtime_error
// with the reason when the dashboard cannot be reached, rejects the token, answers with an error, or reports no
// live node with CPUs.
ClusterCpus query_cluster_cpus(const std::string& dashboard_url);

}  // namespace curator

#endif
