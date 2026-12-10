#ifndef CURATOR_RAY_API_CLUSTER_CPUS_H
#define CURATOR_RAY_API_CLUSTER_CPUS_H

// The nodes and resources of the Ray cluster, read from the dashboard: the C++ Ray API has no resource query, so the
// driver asks the dashboard's node summary (GET /nodes?view=summary). Only ALIVE nodes count (raylet.state). The CPUs
// are the sum of raylet.resourcesTotal.CPU and the GPUs the sum of raylet.resourcesTotal.GPU (0 when a node has none).
// The request carries "x-ray-authorization: Bearer <token>" when a token is found, looked up as Ray does:
// RAY_AUTH_TOKEN, then the file named by RAY_AUTH_TOKEN_PATH, then ~/.ray/auth_token.

#include "curator/backends/ray.h"

#include <cstddef>
#include <string>
#include <vector>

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

// The ALIVE nodes of the cluster, from the same reply, in the reply's order. For each node:
//   node_id      raylet.nodeId
//   ip           raylet.nodeManagerAddress, or the node's top-level "ip" when that is absent. Ray names the node's
//                resource "node:<ip>" after the address its raylet was started with (ray/_private/
//                resource_and_label_spec.py 249), which is the raylet's address.
//   cpus, gpus   raylet.resourcesTotal.CPU and .GPU (0 when absent)
//   gpu_indices  the "index" of each entry of the node's top-level "gpus" list (the reporter's physical GPUs), sorted,
//                the first `gpus` of them, as upstream _get_gpus caps the list to Ray's count. Without a "gpus" list,
//                0..gpus-1 (the indices are then assumed, not read).
// Throws std::runtime_error when the dashboard cannot be reached or rejects the request, the reply is malformed, an
// ALIVE node has no node id or IP, its GPU list has fewer indices than its GPU count, or no node is ALIVE.
std::vector<ClusterNode> query_cluster_nodes(const std::string& dashboard_url);

// The parser behind query_cluster_nodes, on the body of a /nodes?view=summary reply (no network access).
std::vector<ClusterNode> parse_cluster_nodes_summary(const std::string& body);

// Pinning an actor to a node. Every Ray node has the resource "node:<ip>" (value 1.0, NODE_ID_PREFIX + the node IP).
// An actor that requests a sliver of it can only be scheduled on that node, which is the hard placement upstream
// asks for with NodeAffinitySchedulingStrategy(node_id, soft=False) (actor_pool.py 716-727).
const char* const kNodeResourcePrefix = "node:";
const double kNodePinAmount = 0.001;

struct NodePin {
    std::string resource;
    double amount;
};

// The pin of the node with id `node_id` among `nodes`. Throws std::runtime_error when no node has that id: a name that
// is not a Ray node (a virtual node) cannot be pinned, and the actor must not start somewhere else.
NodePin node_pin_for(const std::vector<ClusterNode>& nodes, const std::string& node_id);

}  // namespace curator

#endif
