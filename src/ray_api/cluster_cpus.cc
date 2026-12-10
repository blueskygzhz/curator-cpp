#include "cluster_cpus.h"

#include "curator/stages/text/io/jsonl.h"

#include <netdb.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <utility>
#include <vector>

namespace curator {
namespace {

// The dashboard's default port (ray start --include-dashboard). Hard-coded: this file is compiled into the
// standalone driver too, which does not link core/constants.cc.
const char* const kDefaultDashboardPort = "8265";
const int kRequestTimeoutSeconds = 10;

struct DashboardUrl {
    std::string host;  // without brackets for IPv6
    std::string port;
    std::string base;  // http://host:port as the operator sees it
    std::string authority() const {
        return (host.find(':') != std::string::npos ? "[" + host + "]" : host) + ":" + port;
    }
};

std::string trim(const std::string& text) {
    std::size_t begin = 0;
    std::size_t end = text.size();
    while (begin < end && std::isspace(static_cast<unsigned char>(text[begin]))) {
        ++begin;
    }
    while (end > begin && std::isspace(static_cast<unsigned char>(text[end - 1]))) {
        --end;
    }
    return text.substr(begin, end - begin);
}

std::string lower(std::string text) {
    for (char& c : text) {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    return text;
}

// Splits "host[:port]" or "[v6][:port]" (the port defaults to the dashboard port).
void split_host_port(const std::string& authority, std::string* host, std::string* port) {
    if (!authority.empty() && authority[0] == '[') {
        const std::size_t close = authority.find(']');
        if (close == std::string::npos) {
            throw std::runtime_error("malformed IPv6 address: " + authority);
        }
        *host = authority.substr(1, close - 1);
        if (close + 1 == authority.size()) {
            *port = kDefaultDashboardPort;
        } else if (authority[close + 1] == ':') {
            *port = authority.substr(close + 2);
        } else {
            throw std::runtime_error("malformed address: " + authority);
        }
    } else {
        const std::size_t colon = authority.rfind(':');
        if (colon == std::string::npos) {
            *host = authority;
            *port = kDefaultDashboardPort;
        } else {
            *host = authority.substr(0, colon);
            *port = authority.substr(colon + 1);
        }
    }
    if (host->empty()) {
        throw std::runtime_error("no host in address: " + authority);
    }
    if (port->empty() || port->find_first_not_of("0123456789") != std::string::npos) {
        throw std::runtime_error("invalid port in address: " + authority);
    }
}

DashboardUrl parse_dashboard_url(const std::string& url) {
    const std::string scheme = "http://";
    if (url.compare(0, scheme.size(), scheme) != 0) {
        throw std::runtime_error("--dashboard must be an http:// URL (for example http://127.0.0.1:8265), got: " +
                                 url);
    }
    const std::string rest = url.substr(scheme.size());
    const std::size_t slash = rest.find('/');
    if (slash != std::string::npos && rest.substr(slash) != "/") {
        throw std::runtime_error("--dashboard takes only http://host:port, got: " + url);
    }
    DashboardUrl parsed;
    split_host_port(slash == std::string::npos ? rest : rest.substr(0, slash), &parsed.host, &parsed.port);
    parsed.base = scheme + parsed.authority();
    return parsed;
}

// The token lookup order of Ray's token auth: RAY_AUTH_TOKEN, RAY_AUTH_TOKEN_PATH, ~/.ray/auth_token.
// Returns "" when none is set or readable (the request is then sent without the header).
std::string read_auth_token() {
    if (const char* token = std::getenv("RAY_AUTH_TOKEN")) {
        if (*token != '\0') {
            return trim(token);
        }
    }
    std::string path;
    if (const char* override_path = std::getenv("RAY_AUTH_TOKEN_PATH")) {
        path = override_path;
    } else if (const char* home = std::getenv("HOME")) {
        path = std::string(home) + "/.ray/auth_token";
    }
    if (path.empty()) {
        return "";
    }
    std::ifstream in(path.c_str(), std::ios::binary);
    if (!in) {
        return "";
    }
    std::ostringstream buffer;
    buffer << in.rdbuf();
    return trim(buffer.str());
}

// Decodes a Transfer-Encoding: chunked body. Throws on malformed chunk framing.
std::string decode_chunked(const std::string& raw) {
    std::string body;
    std::size_t pos = 0;
    for (;;) {
        const std::size_t eol = raw.find("\r\n", pos);
        if (eol == std::string::npos) {
            throw std::runtime_error("truncated chunked body");
        }
        std::string size_text = raw.substr(pos, eol - pos);
        const std::size_t extension = size_text.find(';');
        if (extension != std::string::npos) {
            size_text.erase(extension);
        }
        char* end = nullptr;
        const unsigned long size = std::strtoul(size_text.c_str(), &end, 16);
        if (end == size_text.c_str()) {
            throw std::runtime_error("malformed chunk size");
        }
        pos = eol + 2;
        if (size == 0) {
            return body;
        }
        if (pos + size > raw.size()) {
            throw std::runtime_error("truncated chunk");
        }
        body.append(raw, pos, size);
        pos += size + 2;
    }
}

struct HttpReply {
    int status = 0;
    std::string body;
};

// One GET over a fresh connection (Connection: close), like ray_job.cc's client but self-contained.
HttpReply http_get(const DashboardUrl& url, const std::string& path, const std::string& token) {
    addrinfo hints;
    std::memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* resolved = nullptr;
    const int resolve = getaddrinfo(url.host.c_str(), url.port.c_str(), &hints, &resolved);
    if (resolve != 0) {
        throw std::runtime_error("cannot resolve Ray dashboard host " + url.host + ": " + gai_strerror(resolve));
    }
    int fd = -1;
    std::string last_error = "no usable address";
    for (addrinfo* candidate = resolved; candidate != nullptr; candidate = candidate->ai_next) {
        fd = socket(candidate->ai_family, candidate->ai_socktype, candidate->ai_protocol);
        if (fd < 0) {
            last_error = std::strerror(errno);
            continue;
        }
        timeval timeout;
        timeout.tv_sec = kRequestTimeoutSeconds;
        timeout.tv_usec = 0;
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof timeout);
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof timeout);
        if (connect(fd, candidate->ai_addr, candidate->ai_addrlen) == 0) {
            break;
        }
        last_error = std::strerror(errno);
        close(fd);
        fd = -1;
    }
    freeaddrinfo(resolved);
    if (fd < 0) {
        throw std::runtime_error("cannot reach Ray dashboard at " + url.base + ": " + last_error);
    }

    std::string request = "GET " + path + " HTTP/1.1\r\nHost: " + url.authority() +
                          "\r\nAccept: application/json\r\nConnection: close\r\n";
    if (!token.empty()) {
        request += "x-ray-authorization: Bearer " + token + "\r\n";
    }
    request += "\r\n";
    std::size_t sent = 0;
    while (sent < request.size()) {
        const ssize_t n = send(fd, request.data() + sent, request.size() - sent, 0);
        if (n <= 0) {
            close(fd);
            throw std::runtime_error("send to Ray dashboard at " + url.base + " failed: " +
                                     std::string(std::strerror(errno)));
        }
        sent += static_cast<std::size_t>(n);
    }

    std::string raw;
    char buffer[65536];
    for (;;) {
        const ssize_t n = recv(fd, buffer, sizeof buffer, 0);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            const bool timed_out = errno == EAGAIN || errno == EWOULDBLOCK;
            close(fd);
            throw std::runtime_error(timed_out ? "Ray dashboard at " + url.base + " did not answer in time"
                                               : "receive from Ray dashboard at " + url.base + " failed: " +
                                                     std::string(std::strerror(errno)));
        }
        if (n == 0) {
            break;
        }
        raw.append(buffer, static_cast<std::size_t>(n));
    }
    close(fd);

    const std::size_t header_end = raw.find("\r\n\r\n");
    if (raw.compare(0, 5, "HTTP/") != 0 || header_end == std::string::npos) {
        throw std::runtime_error("malformed HTTP reply from Ray dashboard at " + url.base);
    }
    HttpReply reply;
    std::istringstream status_line(raw.substr(0, raw.find("\r\n")));
    std::string version;
    status_line >> version >> reply.status;
    reply.body = raw.substr(header_end + 4);
    if (lower(raw.substr(0, header_end)).find("transfer-encoding: chunked") != std::string::npos) {
        // A framing error is left to the JSON parser, which reports it with the rest of the reply.
        try {
            reply.body = decode_chunked(reply.body);
        } catch (const std::exception&) {
        }
    }
    return reply;
}

// The raw JSON fragment of `key` in a decoded object, or nullptr when the key is absent.
const std::string* fragment_of(const DocumentBatch::Record& object, const char* key) {
    const auto found = object.find(key);
    return found == object.end() ? nullptr : &found->second;
}

// The value of a JSON string fragment. Throws when the fragment is not a string.
std::string string_of(const std::string& fragment, const std::string& what) {
    if (fragment.empty() || fragment[0] != '"') {
        throw std::runtime_error(what + " is not a string");
    }
    return decode_json_string(fragment);
}

// The value of a JSON number fragment. Throws when the fragment is not a number.
double number_of(const std::string& fragment, const std::string& what) {
    if (fragment.empty() || (fragment[0] != '-' && (fragment[0] < '0' || fragment[0] > '9'))) {
        throw std::runtime_error(what + " is not a number: " + fragment);
    }
    return std::strtod(fragment.c_str(), nullptr);
}

// The fields of a JSON object fragment. Throws when the fragment is not an object.
DocumentBatch::Record object_of(const std::string& fragment, const std::string& what) {
    if (fragment.empty() || fragment[0] != '{') {
        throw std::runtime_error(what + " is not an object");
    }
    return decode_json_object(fragment);
}

// A numeric field of an object: `fallback` when the key is absent or null.
double number_field(const DocumentBatch::Record& object, const char* key, double fallback, const std::string& what) {
    const std::string* fragment = fragment_of(object, key);
    if (fragment == nullptr || *fragment == "null") {
        return fallback;
    }
    return number_of(*fragment, what);
}

// One GET of the node summary. Throws with the reason when the dashboard rejects the token or answers with an error.
HttpReply fetch_node_summary(const DashboardUrl& url) {
    const HttpReply reply = http_get(url, "/nodes?view=summary", read_auth_token());
    if (reply.status == 401 || reply.status == 403) {
        throw std::runtime_error("Ray dashboard at " + url.base + " rejected the request (HTTP " +
                                 std::to_string(reply.status) +
                                 "): set RAY_AUTH_TOKEN, RAY_AUTH_TOKEN_PATH or ~/.ray/auth_token to the cluster "
                                 "token, or pass --cluster-cpus N");
    }
    if (reply.status != 200) {
        throw std::runtime_error("Ray dashboard at " + url.base + " answered HTTP " +
                                 std::to_string(reply.status) + " to /nodes?view=summary");
    }
    return reply;
}

// The node objects (raw JSON) of a /nodes?view=summary reply, in order. Throws when the dashboard reported a failure
// or the reply has no data.summary. Uses the project's JSON decoder: each level is a raw-fragment map.
std::vector<std::string> summary_nodes(const std::string& body) {
    const DocumentBatch::Record top = decode_json_object(body);
    const auto result = top.find("result");
    if (result != top.end() && result->second == "false") {
        const auto msg = top.find("msg");
        throw std::runtime_error("dashboard reported failure: " +
                                 (msg == top.end() ? std::string("no message") : decode_json_string(msg->second)));
    }
    const auto data = top.find("data");
    if (data == top.end()) {
        throw std::runtime_error("reply has no data field");
    }
    const DocumentBatch::Record data_object = decode_json_object(data->second);
    const auto summary = data_object.find("summary");
    if (summary == data_object.end()) {
        throw std::runtime_error("reply has no data.summary field");
    }
    return decode_json_array(summary->second);
}

// Sums raylet.resourcesTotal.<resource> over the ALIVE nodes of a /nodes?view=summary reply.
double alive_resource_in_summary(const std::string& body, const char* resource, std::size_t* live_nodes) {
    double total = 0.0;
    std::size_t live = 0;
    for (const std::string& node_json : summary_nodes(body)) {
        const DocumentBatch::Record node = decode_json_object(node_json);
        const auto raylet_fragment = node.find("raylet");
        if (raylet_fragment == node.end() || raylet_fragment->second.empty() || raylet_fragment->second[0] != '{') {
            continue;
        }
        const DocumentBatch::Record raylet = decode_json_object(raylet_fragment->second);
        const auto state = raylet.find("state");
        if (state == raylet.end() || decode_json_string(state->second) != "ALIVE") {
            continue;
        }
        ++live;
        const auto resources = raylet.find("resourcesTotal");
        if (resources == raylet.end() || resources->second.empty() || resources->second[0] != '{') {
            continue;
        }
        const DocumentBatch::Record totals = decode_json_object(resources->second);
        const auto amount = totals.find(resource);
        if (amount == totals.end()) {
            continue;
        }
        if (amount->second.empty() ||
            (amount->second[0] != '-' && (amount->second[0] < '0' || amount->second[0] > '9'))) {
            throw std::runtime_error(std::string("raylet.resourcesTotal.") + resource + " is not a number: " +
                                     amount->second);
        }
        total += std::strtod(amount->second.c_str(), nullptr);
    }
    *live_nodes = live;
    return total;
}

// The CPUs of the ALIVE nodes (raylet.resourcesTotal.CPU), and the live node count.
double alive_cpus_in_summary(const std::string& body, std::size_t* live_nodes) {
    return alive_resource_in_summary(body, "CPU", live_nodes);
}

// The GPUs of the ALIVE nodes (raylet.resourcesTotal.GPU). A node without the key has no GPU: 0 when none does.
double alive_gpus_in_summary(const std::string& body) {
    std::size_t live_nodes = 0;
    return alive_resource_in_summary(body, "GPU", &live_nodes);
}

// The GPU indices of a node: the "index" of each entry of its top-level "gpus" list, sorted, the first `count` of them
// (the list is capped to Ray's GPU count, as upstream _get_gpus does). A node without a list has 0..count-1.
std::vector<int> gpu_indices_of(const DocumentBatch::Record& node, const std::string& node_id, std::size_t count) {
    std::vector<int> indices;
    const std::string* list = fragment_of(node, "gpus");
    if (list != nullptr && !list->empty() && (*list)[0] == '[') {
        for (const std::string& gpu_json : decode_json_array(*list)) {
            const DocumentBatch::Record gpu = object_of(gpu_json, "node " + node_id + " gpus entry");
            const std::string* index = fragment_of(gpu, "index");
            if (index == nullptr) {
                throw std::runtime_error("node " + node_id + " has a GPU entry with no index");
            }
            const double value = number_of(*index, "node " + node_id + " GPU index");
            if (value < 0.0 || value > 255.0 || value != std::floor(value)) {
                throw std::runtime_error("node " + node_id + " has GPU index " + *index + ", not an integer in 0..255");
            }
            indices.push_back(static_cast<int>(value));
        }
    }
    if (indices.empty()) {
        for (std::size_t i = 0; i < count; ++i) {
            indices.push_back(static_cast<int>(i));
        }
        return indices;
    }
    std::sort(indices.begin(), indices.end());
    indices.erase(std::unique(indices.begin(), indices.end()), indices.end());
    if (indices.size() < count) {
        throw std::runtime_error("node " + node_id + " has " + std::to_string(count) + " GPUs but its GPU list names " +
                                 std::to_string(indices.size()));
    }
    indices.resize(count);
    return indices;
}

}  // namespace

std::string dashboard_url_for_address(const std::string& ray_address) {
    std::string address = ray_address;
    if (address.compare(0, 6, "ray://") == 0) {
        address = address.substr(6);
    }
    if (address.empty() || address == "auto") {
        throw std::runtime_error(
            "cannot read the cluster CPUs: no literal cluster address to derive the dashboard from "
            "(pass --ray-address HOST:PORT or --dashboard URL, or --cluster-cpus N)");
    }
    std::string host;
    std::string port;
    split_host_port(address, &host, &port);
    DashboardUrl url;
    url.host = host;
    url.port = kDefaultDashboardPort;
    url.base = "http://" + url.authority();
    return url.base;
}

ClusterCpus query_cluster_cpus(const std::string& dashboard_url) {
    const DashboardUrl url = parse_dashboard_url(dashboard_url);
    const HttpReply reply = fetch_node_summary(url);
    ClusterCpus result;
    result.dashboard = url.base;
    try {
        result.cpus = alive_cpus_in_summary(reply.body, &result.live_nodes);
        result.gpus = alive_gpus_in_summary(reply.body);
    } catch (const std::exception& error) {
        throw std::runtime_error("cannot read the node summary from " + url.base + ": " + error.what());
    }
    if (result.live_nodes == 0) {
        throw std::runtime_error("Ray dashboard at " + url.base + " reports no live node; pass --cluster-cpus N");
    }
    if (result.cpus <= 0.0) {
        throw std::runtime_error("the live nodes at " + url.base +
                                 " report no CPU resource; pass --cluster-cpus N");
    }
    return result;
}

std::vector<ClusterNode> parse_cluster_nodes_summary(const std::string& body) {
    std::vector<ClusterNode> nodes;
    for (const std::string& node_json : summary_nodes(body)) {
        const DocumentBatch::Record node = decode_json_object(node_json);
        // A node without a raylet object is not ALIVE, as in alive_resource_in_summary.
        const std::string* raylet_fragment = fragment_of(node, "raylet");
        if (raylet_fragment == nullptr || raylet_fragment->empty() || (*raylet_fragment)[0] != '{') {
            continue;
        }
        const DocumentBatch::Record raylet = decode_json_object(*raylet_fragment);
        const std::string* state = fragment_of(raylet, "state");
        if (state == nullptr || string_of(*state, "raylet.state") != "ALIVE") {
            continue;
        }
        const std::string* id_fragment = fragment_of(raylet, "nodeId");
        if (id_fragment == nullptr) {
            throw std::runtime_error("an ALIVE node has no raylet.nodeId");
        }
        ClusterNode cluster_node;
        cluster_node.node_id = string_of(*id_fragment, "raylet.nodeId");
        const std::string* address = fragment_of(raylet, "nodeManagerAddress");
        if (address == nullptr || *address == "null") {
            address = fragment_of(node, "ip");
        }
        if (address == nullptr || *address == "null") {
            throw std::runtime_error("ALIVE node " + cluster_node.node_id +
                                     " has no IP (raylet.nodeManagerAddress or ip)");
        }
        cluster_node.ip = string_of(*address, "node " + cluster_node.node_id + " IP");
        if (cluster_node.ip.empty()) {
            throw std::runtime_error("ALIVE node " + cluster_node.node_id + " has an empty IP");
        }
        const std::string* resources = fragment_of(raylet, "resourcesTotal");
        if (resources != nullptr && *resources != "null") {
            const DocumentBatch::Record totals = object_of(*resources, "raylet.resourcesTotal");
            cluster_node.cpus = number_field(totals, "CPU", 0.0, "raylet.resourcesTotal.CPU");
            cluster_node.gpus = number_field(totals, "GPU", 0.0, "raylet.resourcesTotal.GPU");
        }
        if (cluster_node.gpus < 0.0 || cluster_node.gpus != std::floor(cluster_node.gpus)) {
            throw std::runtime_error("node " + cluster_node.node_id + " reports " + std::to_string(cluster_node.gpus) +
                                     " GPUs, not a whole number");
        }
        cluster_node.gpu_indices =
            gpu_indices_of(node, cluster_node.node_id, static_cast<std::size_t>(cluster_node.gpus));
        nodes.push_back(cluster_node);
    }
    if (nodes.empty()) {
        throw std::runtime_error("the dashboard reports no live node");
    }
    return nodes;
}

std::vector<ClusterNode> query_cluster_nodes(const std::string& dashboard_url) {
    const DashboardUrl url = parse_dashboard_url(dashboard_url);
    const HttpReply reply = fetch_node_summary(url);
    try {
        return parse_cluster_nodes_summary(reply.body);
    } catch (const std::exception& error) {
        throw std::runtime_error("cannot read the node summary from " + url.base + ": " + error.what());
    }
}

NodePin node_pin_for(const std::vector<ClusterNode>& nodes, const std::string& node_id) {
    for (const ClusterNode& node : nodes) {
        if (node.node_id != node_id) {
            continue;
        }
        if (node.ip.empty()) {
            throw std::runtime_error("node " + node_id + " has no IP, so its node resource cannot pin an actor");
        }
        NodePin pin;
        pin.resource = std::string(kNodeResourcePrefix) + node.ip;
        pin.amount = kNodePinAmount;
        return pin;
    }
    throw std::runtime_error("node " + node_id +
                             " is not a node of the Ray cluster, so an actor cannot be pinned to it");
}

}  // namespace curator
