// Unit checks for the node discovery of curator-ray-api (src/ray_api/cluster_cpus.{h,cc}) and the node pin that
// RayActorRuntime applies to each actor. No Ray runtime and no network: parse_cluster_nodes_summary reads a fixed
// /nodes?view=summary reply, and node_pin_for maps a node id to its resource.
//
// Each CHECK counts one assertion; the program prints how many ran and exits non-zero when one failed.

#include "cluster_cpus.h"

#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

int checks = 0;
int failures = 0;

#define CHECK(condition)                                                            \
    do {                                                                            \
        ++checks;                                                                   \
        if (!(condition)) {                                                         \
            ++failures;                                                             \
            std::cerr << __FILE__ << ":" << __LINE__ << ": check failed: " #condition \
                      << "\n";                                                      \
        }                                                                           \
    } while (0)

// True when `action` throws std::runtime_error and the message contains `expected`.
template <typename Action>
bool throws_with(Action action, const std::string& expected) {
    try {
        action();
    } catch (const std::runtime_error& error) {
        return std::string(error.what()).find(expected) != std::string::npos;
    } catch (...) {
        return false;
    }
    return false;
}

// A reply with the given node objects, as /nodes?view=summary returns them under data.summary.
std::string summary_of(const std::string& nodes_json) {
    return R"JSON({"result": true, "msg": "Node summary fetched.", "data": {"summary": [)JSON" + nodes_json + "]}}";
}

// The reply of a three-node cluster: one ALIVE node with two GPUs (listed out of order), one DEAD node that must be
// left out, and one ALIVE CPU-only node. The GPU list is the reporter's physical list, and the GPU total is raylet's.
const char* const kThreeNodes = R"JSON({"result": true, "msg": "Node summary fetched.", "data": {"summary": [
 {"ip": "10.0.0.1",
  "gpus": [{"index": 3, "name": "GPU-A"}, {"index": 1, "name": "GPU-A"}],
  "raylet": {"nodeId": "aaaa", "nodeManagerAddress": "10.0.0.1", "state": "ALIVE",
             "resourcesTotal": {"CPU": 16.0, "GPU": 2.0, "node:10.0.0.1": 1.0}}},
 {"ip": "10.0.0.9",
  "raylet": {"nodeId": "dead", "nodeManagerAddress": "10.0.0.9", "state": "DEAD",
             "resourcesTotal": {"CPU": 64.0, "GPU": 8.0}}},
 {"ip": "10.0.0.2",
  "raylet": {"nodeId": "cccc", "nodeManagerAddress": "10.0.0.2", "state": "ALIVE",
             "resourcesTotal": {"CPU": 8.0}}}
]}})JSON";

void check_three_node_reply() {
    const std::vector<curator::ClusterNode> nodes = curator::parse_cluster_nodes_summary(kThreeNodes);
    // The DEAD node is filtered out; the rest keep the reply's order.
    CHECK(nodes.size() == 2);
    if (nodes.size() != 2) {
        return;
    }
    CHECK(nodes[0].node_id == "aaaa");
    CHECK(nodes[0].ip == "10.0.0.1");
    CHECK(nodes[0].cpus == 16.0);
    CHECK(nodes[0].gpus == 2.0);
    // The GPU indices are the list's, sorted (the list was 3 then 1).
    CHECK((nodes[0].gpu_indices == std::vector<int>{1, 3}));
    CHECK(nodes[1].node_id == "cccc");
    CHECK(nodes[1].ip == "10.0.0.2");
    CHECK(nodes[1].cpus == 8.0);
    // No GPU key and no GPU list: no GPUs, no indices.
    CHECK(nodes[1].gpus == 0.0);
    CHECK(nodes[1].gpu_indices.empty());
}

void check_gpu_indices() {
    // Without a "gpus" list the GPUs are 0..n-1.
    const std::string no_list = summary_of(
        R"JSON({"raylet": {"nodeId": "dddd", "nodeManagerAddress": "10.0.0.4", "state": "ALIVE",
                           "resourcesTotal": {"CPU": 4.0, "GPU": 2.0}}})JSON");
    const std::vector<curator::ClusterNode> plain = curator::parse_cluster_nodes_summary(no_list);
    CHECK(plain.size() == 1);
    if (plain.size() == 1) {
        CHECK((plain[0].gpu_indices == std::vector<int>{0, 1}));
    }

    // A list longer than Ray's GPU count is capped to the first `gpus` indices, as upstream _get_gpus does.
    const std::string capped = summary_of(
        R"JSON({"gpus": [{"index": 2}, {"index": 0}, {"index": 1}],
                "raylet": {"nodeId": "eeee", "nodeManagerAddress": "10.0.0.5", "state": "ALIVE",
                           "resourcesTotal": {"CPU": 4.0, "GPU": 2.0}}})JSON");
    const std::vector<curator::ClusterNode> capped_nodes = curator::parse_cluster_nodes_summary(capped);
    CHECK(capped_nodes.size() == 1);
    if (capped_nodes.size() == 1) {
        CHECK((capped_nodes[0].gpu_indices == std::vector<int>{0, 1}));
    }

    // Fewer indices in the list than Ray's GPU count is an error, not a silent undercount.
    CHECK(throws_with(
        [&] {
            curator::parse_cluster_nodes_summary(summary_of(
                R"JSON({"gpus": [{"index": 0}],
                        "raylet": {"nodeId": "ffff", "nodeManagerAddress": "10.0.0.6", "state": "ALIVE",
                                   "resourcesTotal": {"CPU": 4.0, "GPU": 2.0}}})JSON"));
        },
        "GPU list names 1"));

    // An index outside 0..255 (one byte in the allocator) is an error.
    CHECK(throws_with(
        [&] {
            curator::parse_cluster_nodes_summary(summary_of(
                R"JSON({"gpus": [{"index": 300}],
                        "raylet": {"nodeId": "gggg", "nodeManagerAddress": "10.0.0.7", "state": "ALIVE",
                                   "resourcesTotal": {"CPU": 4.0, "GPU": 1.0}}})JSON"));
        },
        "not an integer in 0..255"));

    // A fractional GPU count is an error.
    CHECK(throws_with(
        [&] {
            curator::parse_cluster_nodes_summary(summary_of(
                R"JSON({"raylet": {"nodeId": "hhhh", "nodeManagerAddress": "10.0.0.8", "state": "ALIVE",
                                   "resourcesTotal": {"CPU": 4.0, "GPU": 1.5}}})JSON"));
        },
        "not a whole number"));
}

void check_ip_and_id() {
    // The raylet's nodeManagerAddress is the IP; the top-level "ip" is the fallback.
    const std::vector<curator::ClusterNode> preferred = curator::parse_cluster_nodes_summary(summary_of(
        R"JSON({"ip": "10.9.9.9",
                "raylet": {"nodeId": "iiii", "nodeManagerAddress": "10.0.0.10", "state": "ALIVE",
                           "resourcesTotal": {"CPU": 4.0}}})JSON"));
    CHECK(preferred.size() == 1);
    if (preferred.size() == 1) {
        CHECK(preferred[0].ip == "10.0.0.10");
    }

    const std::vector<curator::ClusterNode> fallback = curator::parse_cluster_nodes_summary(summary_of(
        R"JSON({"ip": "10.0.0.7", "raylet": {"nodeId": "jjjj", "state": "ALIVE", "resourcesTotal": {"CPU": 4.0}}})JSON"));
    CHECK(fallback.size() == 1);
    if (fallback.size() == 1) {
        CHECK(fallback[0].ip == "10.0.0.7");
    }

    // An ALIVE node with no IP at all is an error: the node cannot be pinned.
    CHECK(throws_with(
        [&] {
            curator::parse_cluster_nodes_summary(summary_of(
                R"JSON({"raylet": {"nodeId": "kkkk", "state": "ALIVE", "resourcesTotal": {"CPU": 4.0}}})JSON"));
        },
        "has no IP"));

    // An ALIVE node with no node id is an error.
    CHECK(throws_with(
        [&] {
            curator::parse_cluster_nodes_summary(summary_of(
                R"JSON({"ip": "10.0.0.11", "raylet": {"state": "ALIVE", "resourcesTotal": {"CPU": 4.0}}})JSON"));
        },
        "no raylet.nodeId"));

    // A DEAD node with no IP is skipped, not an error.
    const std::vector<curator::ClusterNode> dead_without_ip = curator::parse_cluster_nodes_summary(summary_of(
        R"JSON({"raylet": {"nodeId": "llll", "state": "DEAD", "resourcesTotal": {"CPU": 4.0}}},
               {"ip": "10.0.0.12", "raylet": {"nodeId": "mmmm", "nodeManagerAddress": "10.0.0.12", "state": "ALIVE",
                                              "resourcesTotal": {"CPU": 4.0}}})JSON"));
    CHECK(dead_without_ip.size() == 1);
    if (dead_without_ip.size() == 1) {
        CHECK(dead_without_ip[0].node_id == "mmmm");
    }
}

void check_reply_errors() {
    // A reply that reports failure carries its message.
    CHECK(throws_with([] { curator::parse_cluster_nodes_summary(R"JSON({"result": false, "msg": "boom"})JSON"); },
                      "dashboard reported failure: boom"));
    // No ALIVE node at all is an error (the caller has nothing to schedule on).
    CHECK(throws_with(
        [] {
            curator::parse_cluster_nodes_summary(summary_of(
                R"JSON({"ip": "10.0.0.9", "raylet": {"nodeId": "dead", "state": "DEAD", "resourcesTotal": {"CPU": 4.0}}})JSON"));
        },
        "no live node"));
    // A reply with no summary is malformed.
    CHECK(throws_with([] { curator::parse_cluster_nodes_summary(R"JSON({"result": true, "data": {}})JSON"); },
                      "no data.summary"));
}

void check_pins() {
    const std::vector<curator::ClusterNode> nodes = curator::parse_cluster_nodes_summary(kThreeNodes);
    // The pin is the node's own resource, "node:<ip>", at 0.001.
    CHECK(std::string(curator::kNodeResourcePrefix) == "node:");
    CHECK(curator::kNodePinAmount == 0.001);
    const curator::NodePin pin = curator::node_pin_for(nodes, "aaaa");
    CHECK(pin.resource == "node:10.0.0.1");
    CHECK(pin.amount == 0.001);
    CHECK(curator::node_pin_for(nodes, "cccc").resource == "node:10.0.0.2");

    // A node id that is not a Ray node (a virtual node, or none) is an error, never a silent placement.
    CHECK(throws_with([&] { curator::node_pin_for(nodes, "node-0"); }, "is not a node of the Ray cluster"));
    CHECK(throws_with([&] { curator::node_pin_for(nodes, ""); }, "is not a node of the Ray cluster"));
    // A dead node is not in the list, so it cannot be pinned to.
    CHECK(throws_with([&] { curator::node_pin_for(nodes, "dead"); }, "is not a node of the Ray cluster"));
    // An empty list pins nothing.
    CHECK(throws_with([] { curator::node_pin_for(std::vector<curator::ClusterNode>(), "aaaa"); },
                      "is not a node of the Ray cluster"));

    // A node in the list with no IP cannot be pinned.
    std::vector<curator::ClusterNode> no_ip(1);
    no_ip[0].node_id = "noip";
    CHECK(throws_with([&] { curator::node_pin_for(no_ip, "noip"); }, "has no IP"));
}

}  // namespace

int main() {
    check_three_node_reply();
    check_gpu_indices();
    check_ip_and_id();
    check_reply_errors();
    check_pins();
    if (failures != 0) {
        std::cerr << "curator-ray-cluster-nodes-tests: " << failures << " of " << checks << " checks failed\n";
        return 1;
    }
    std::cout << "curator-ray-cluster-nodes-tests: " << checks << " checks passed\n";
    return 0;
}
