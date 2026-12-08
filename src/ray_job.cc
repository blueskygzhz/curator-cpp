// curator-ray: submit curator-cpp pipelines to a Ray cluster from C++.
//
// The C++ binary is the production entry point. It talks to the Ray dashboard's
// Job Submission HTTP API (the officially supported, language-neutral integration
// surface), staging the curator-cpp binary together with the tools/curator_ray
// scheduler package as the job's working_dir so the job is self-contained.
//
// Usage:
//   curator-ray --dashboard http://127.0.0.1:8265 \
//       --input-dir /data/in --output-dir /data/out \
//       --files-per-partition 8 --curator-cpp ./build/curator-cpp \
//       --pkg-dir ./tools/curator_ray \
//       -- score-filter --filter word-count --min 5 --max 200 --score-field wc
//
// Notes:
//   * --input-dir/--output-dir must be visible from the cluster (shared storage).
//   * Token auth (Ray >= 2.59): --token, --token-file, or the default
//     ~/.ray/auth_token (see `ray get-auth-token --generate`).
//   * Everything after `--` is the curator-cpp pipeline command.

#include <arpa/inet.h>
#include <netdb.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include "curator/backends/utils.h"
#include "curator/stages/detail/fragments.h"
#include "curator/stages/text/io/jsonl.h"

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {

// ---- minimal HTTP/1.1 client -------------------------------------------------------------

struct HttpResponse {
    int status;
    std::string body;
};

std::string url_host(const std::string& url, std::string* port, std::string* path) {
    std::string rest = url;
    const std::string scheme = "http://";
    if (rest.compare(0, scheme.size(), scheme) == 0) {
        rest = rest.substr(scheme.size());
    }
    const std::string slash = "/";
    const std::size_t slash_pos = rest.find('/');
    std::string authority = slash_pos == std::string::npos ? rest : rest.substr(0, slash_pos);
    *path = slash_pos == std::string::npos ? "/" : rest.substr(slash_pos);
    const std::size_t colon = authority.rfind(':');
    if (colon == std::string::npos) {
        *port = "80";
        return authority;
    }
    *port = authority.substr(colon + 1);
    return authority.substr(0, colon);
}

HttpResponse http_request(const std::string& method, const std::string& url,
                          const std::vector<std::pair<std::string, std::string>>& headers,
                          const std::string& body, int timeout_seconds) {
    std::string port, path;
    const std::string host = url_host(url, &port, &path);

    addrinfo hints;
    std::memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* resolved = nullptr;
    if (getaddrinfo(host.c_str(), port.c_str(), &hints, &resolved) != 0 || resolved == nullptr) {
        throw std::runtime_error("cannot resolve dashboard host: " + host);
    }
    const int fd = socket(resolved->ai_family, resolved->ai_socktype, resolved->ai_protocol);
    if (fd < 0) {
        freeaddrinfo(resolved);
        throw std::runtime_error("socket() failed: " + std::string(std::strerror(errno)));
    }
    timeval tv;
    tv.tv_sec = timeout_seconds;
    tv.tv_usec = 0;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
    if (connect(fd, resolved->ai_addr, resolved->ai_addrlen) != 0) {
        close(fd);
        freeaddrinfo(resolved);
        throw std::runtime_error("cannot connect to dashboard at " + url + ": " +
                                 std::string(std::strerror(errno)));
    }
    freeaddrinfo(resolved);

    std::ostringstream request;
    request << method << " " << path << " HTTP/1.1\r\n"
            << "Host: " << host << "\r\n"
            << "Connection: close\r\n";
    for (const auto& header : headers) {
        request << header.first << ": " << header.second << "\r\n";
    }
    if (!body.empty()) {
        request << "Content-Type: application/json\r\n"
                << "Content-Length: " << body.size() << "\r\n";
    }
    request << "\r\n";
    const std::string head = request.str();

    std::size_t sent = 0;
    while (sent < head.size()) {
        const ssize_t n = send(fd, head.data() + sent, head.size() - sent, 0);
        if (n <= 0) {
            close(fd);
            throw std::runtime_error("send() to dashboard failed");
        }
        sent += static_cast<std::size_t>(n);
    }
    sent = 0;
    while (sent < body.size()) {
        const ssize_t n = send(fd, body.data() + sent, body.size() - sent, 0);
        if (n <= 0) {
            close(fd);
            throw std::runtime_error("send() to dashboard failed");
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
            close(fd);
            throw std::runtime_error("recv() from dashboard failed");
        }
        if (n == 0) {
            break;
        }
        raw.append(buffer, static_cast<std::size_t>(n));
    }
    close(fd);

    const std::size_t header_end = raw.find("\r\n\r\n");
    if (raw.compare(0, 5, "HTTP/") != 0 || header_end == std::string::npos) {
        throw std::runtime_error("malformed HTTP response from dashboard");
    }
    std::istringstream status_line(raw.substr(0, raw.find("\r\n")));
    std::string version;
    int status = 0;
    status_line >> version >> status;
    HttpResponse response{status, raw.substr(header_end + 4)};
    return response;
}

// ---- tiny JSON helpers --------------------------------------------------------------------

std::string json_escape(const std::string& text) {
    std::string out;
    for (const char c : text) {
        switch (c) {
            case '"': out += "\\\""; break;
            case '\\': out += "\\\\"; break;
            case '\n': out += "\\n"; break;
            case '\r': out += "\\r"; break;
            case '\t': out += "\\t"; break;
            default:
                if (static_cast<unsigned char>(c) < 0x20) {
                    char buffer[8];
                    std::snprintf(buffer, sizeof buffer, "\\u%04x", c);
                    out += buffer;
                } else {
                    out.push_back(c);
                }
        }
    }
    return out;
}

// Extracts the string value of "key" from a flat JSON object (no nesting inside
// the value itself). Returns "" when absent — sufficient for the job API payloads.
std::string json_find_string(const std::string& json, const std::string& key) {
    const std::string needle = "\"" + key + "\"";
    std::size_t pos = json.find(needle);
    while (pos != std::string::npos) {
        pos = json.find(':', pos + needle.size());
        if (pos == std::string::npos) {
            return "";
        }
        ++pos;
        while (pos < json.size() && (json[pos] == ' ' || json[pos] == '\t')) {
            ++pos;
        }
        if (pos < json.size() && json[pos] == '"') {
            std::string value;
            for (std::size_t i = pos + 1; i < json.size(); ++i) {
                if (json[i] == '\\' && i + 1 < json.size()) {
                    value.push_back(json[i + 1]);
                    ++i;
                } else if (json[i] == '"') {
                    return value;
                } else {
                    value.push_back(json[i]);
                }
            }
            return "";
        }
        pos = json.find(needle, pos);
    }
    return "";
}

// ---- staging ------------------------------------------------------------------------------

bool copy_file(const std::string& from, const std::string& to) {
    std::ifstream in(from.c_str(), std::ios::binary);
    if (!in) {
        return false;
    }
    std::ofstream out(to.c_str(), std::ios::binary | std::ios::trunc);
    out << in.rdbuf();
    return static_cast<bool>(out);
}

std::string make_staging_dir() {
    char templ[] = "/tmp/curator_ray_job_XXXXXX";
    if (mkdtemp(templ) == nullptr) {
        throw std::runtime_error("mkdtemp() failed: " + std::string(std::strerror(errno)));
    }
    return templ;
}

std::string base_name(const std::string& path) {
    const std::size_t slash = path.find_last_of('/');
    return slash == std::string::npos ? path : path.substr(slash + 1);
}

std::string dir_name(const std::string& path) {
    const std::size_t slash = path.find_last_of('/');
    return slash == std::string::npos ? "." : path.substr(0, slash);
}

std::string read_text_file(const std::string& path) {
    std::ifstream in(path.c_str());
    if (!in) {
        throw std::runtime_error("cannot read " + path);
    }
    std::ostringstream buffer;
    buffer << in.rdbuf();
    return buffer.str();
}

std::string shell_quote(const std::string& arg) {
    std::string out = "'";
    for (const char c : arg) {
        if (c == '\'') {
            out += "'\\''";
        } else {
            out.push_back(c);
        }
    }
    out.push_back('\'');
    return out;
}

int run(int argc, char** argv) {
    std::string dashboard, token, token_file = "~/.ray/auth_token", submission_id;
    std::string input_dir, output_dir, cpp_path, pkg_dir = "tools/curator_ray";
    std::string files_per_partition, blocksize, executor_config, existing_config, env_vars;
    std::string mode = "local", working_dir_uri;
    bool verbose = false, keep_staging = false;
    std::vector<std::string> pipeline;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        const auto value = [&](const char* name) -> std::string {
            if (++i == argc || argv[i][0] == '\0') {
                throw std::invalid_argument(std::string("missing value for ") + name);
            }
            return argv[i];
        };
        if (arg == "--dashboard") dashboard = value("--dashboard");
        else if (arg == "--token") token = value("--token");
        else if (arg == "--token-file") token_file = value("--token-file");
        else if (arg == "--submission-id") submission_id = value("--submission-id");
        else if (arg == "--input-dir") input_dir = value("--input-dir");
        else if (arg == "--output-dir") output_dir = value("--output-dir");
        else if (arg == "--curator-cpp") cpp_path = value("--curator-cpp");
        else if (arg == "--pkg-dir") pkg_dir = value("--pkg-dir");
        else if (arg == "--mode") mode = value("--mode");
        else if (arg == "--working-dir-uri") working_dir_uri = value("--working-dir-uri");
        else if (arg == "--files-per-partition") files_per_partition = value("--files-per-partition");
        else if (arg == "--blocksize") blocksize = value("--blocksize");
        else if (arg == "--executor-config") executor_config = value("--executor-config");
        else if (arg == "--existing-executor-config") existing_config = value("--existing-executor-config");
        else if (arg == "--env-vars") env_vars = value("--env-vars");
        else if (arg == "--verbose") verbose = true;
        else if (arg == "--keep-staging") keep_staging = true;
        else if (arg == "--") {
            while (++i < argc) {
                pipeline.emplace_back(argv[i]);
            }
            break;
        } else {
            throw std::invalid_argument("unknown option: " + arg);
        }
    }
    if (dashboard.empty() || input_dir.empty() || output_dir.empty()) {
        throw std::invalid_argument("usage: curator-ray --dashboard URL --input-dir DIR "
                                    "--output-dir DIR --curator-cpp PATH "
                                    "[--mode local|upload|remote] [--working-dir-uri URI] "
                                    "[--files-per-partition N | --blocksize S] "
                                    "[--token TOKEN | --token-file PATH] "
                                    "[--executor-config PATH] [--existing-executor-config PATH] "
                                    "[--env-vars JSON] [--verbose] "
                                    "-- <pipeline args>");
    }
    if (mode != "local" && mode != "upload" && mode != "remote") {
        throw std::invalid_argument("--mode must be local, upload, or remote");
    }
    if (mode == "remote" && working_dir_uri.empty()) {
        throw std::invalid_argument("--mode remote requires --working-dir-uri "
                                    "(a gcs:// or https:// URI)");
    }
    if (pipeline.empty()) {
        throw std::invalid_argument("provide the curator-cpp pipeline command after --");
    }
    if (cpp_path.empty()) {
        throw std::invalid_argument("missing --curator-cpp");
    }
    struct stat info;
    if (stat(cpp_path.c_str(), &info) != 0) {
        throw std::invalid_argument("curator-cpp binary not found: " + cpp_path);
    }

    // Token: explicit > file (default ~/.ray/auth_token). Skip auth when absent.
    if (token.empty()) {
        std::string path = token_file;
        if (path.compare(0, 2, "~/") == 0) {
            const char* home = getenv("HOME");
            if (home != nullptr) {
                path = std::string(home) + path.substr(1);
            }
        }
        std::ifstream in(path.c_str());
        if (in) {
            std::getline(in, token);
            while (!token.empty() && (token.back() == '\n' || token.back() == '\r' ||
                                      token.back() == ' ')) {
                token.pop_back();
            }
        }
    }

    // Resolve the job payload layout per mode:
    //   local : no packaging; the cluster shares the filesystem, entrypoint uses
    //           absolute paths.
    //   upload: stage binary + curator_ray package + configs into a temp dir, upload
    //           it as a runtime_env working_dir package (gcs:// URI) via the helper.
    //   remote: the user uploaded the working_dir already; --working-dir-uri points
    //           at it and the entrypoint uses paths inside it.
    const auto absolute = [](const std::string& path) {
        char resolved[4096];
        if (realpath(path.c_str(), resolved) == nullptr) {
            return path;
        }
        return std::string(resolved);
    };
    cpp_path = absolute(cpp_path);
    pkg_dir = absolute(pkg_dir);
    executor_config = executor_config.empty() ? "" : absolute(executor_config);
    existing_config = existing_config.empty() ? "" : absolute(existing_config);

    const bool packaged = mode != "local";
    std::string staging, cpp_in_job, pkg_in_job;
    if (packaged) {
        staging = make_staging_dir();
        cpp_in_job = "./curator-cpp";
        pkg_in_job = "./curator_ray";
    } else {
        cpp_in_job = cpp_path;
        pkg_in_job = pkg_dir;
    }

    try {
        if (packaged) {
            if (!copy_file(cpp_path, staging + "/curator-cpp")) {
                throw std::runtime_error("cannot copy " + cpp_path + " into staging dir");
            }
            const std::string copy_cmd = "cp -r " + shell_quote(pkg_dir) + " " +
                                         shell_quote(staging + "/curator_ray") +
                                         " 2>/dev/null";
            if (std::system(copy_cmd.c_str()) != 0) {
                throw std::runtime_error("cannot copy curator_ray package from " + pkg_dir);
            }
        }

        // Executor configs are processed here, in C++, against the ported
        // backends/utils.py logic (the authority; the Python scheduler only keeps
        // its own mirror for standalone use): deep-merge, env override warning,
        // num_workers_per_node validation, then env_vars flow into the job's
        // runtime_env so every task inherits them.
        std::vector<std::pair<std::string, std::string>> job_env;
        {
            const auto read_config = [](const std::string& path) {
                std::ifstream in(path.c_str());
                if (!in) {
                    throw std::runtime_error("cannot read config file: " + path);
                }
                std::ostringstream buffer;
                buffer << in.rdbuf();
                return buffer.str();
            };
            curator::JsonMap base_config, override_config;
            const curator::JsonMap* base_ptr = nullptr;
            const curator::JsonMap* override_ptr = nullptr;
            if (!existing_config.empty()) {
                base_config = curator::decode_json_object(read_config(existing_config));
                base_ptr = &base_config;
            }
            if (!executor_config.empty()) {
                override_config = curator::decode_json_object(read_config(executor_config));
                override_ptr = &override_config;
            }
            const curator::JsonMap merged =
                curator::merge_executor_configs(base_ptr, override_ptr);

            std::string warning;
            curator::warn_on_env_var_override(base_ptr, &merged, &warning);
            if (!warning.empty()) {
                std::cerr << warning << '\n';
            }

            const auto nwpn = merged.find("num_workers_per_node");
            if (nwpn != merged.end() && nwpn->second != "null") {
                if (!curator::detail::fragment_is_number(nwpn->second)) {
                    throw std::runtime_error(
                        "num_workers_per_node for stage curator-ray must be a positive number.");
                }
                const double value =
                    curator::validate_num_workers_per_node(true, curator::detail::fragment_to_double(nwpn->second),
                                                           "curator-ray");
                std::cerr << "curator-ray: num_workers_per_node=" << value << '\n';
            }

            const auto env_it = merged.find("runtime_env");
            if (env_it != merged.end() && curator::detail::fragment_is_object(env_it->second)) {
                const curator::JsonMap runtime_env = curator::decode_json_object(env_it->second);
                const auto vars_it = runtime_env.find("env_vars");
                if (vars_it != runtime_env.end() &&
                    curator::detail::fragment_is_object(vars_it->second)) {
                    for (const auto& var : curator::decode_json_object(vars_it->second)) {
                        job_env.emplace_back(var.first, curator::decode_json_string(var.second));
                    }
                }
            }
        }
        if (!env_vars.empty()) {
            // --env-vars JSON object, merged last (wins over config env_vars).
            for (const auto& var : curator::decode_json_object(env_vars)) {
                job_env.emplace_back(var.first, curator::decode_json_string(var.second));
            }
        }

        std::string working_dir = working_dir_uri;
        if (mode == "upload") {
            const std::string helper = pkg_dir + "/upload_pkg.py";
            const std::string command = "python3 " + shell_quote(helper) + " " +
                                        shell_quote(dashboard) + " " +
                                        (token.empty() ? "-" : shell_quote(token)) + " " +
                                        shell_quote(staging) + " 2>/dev/null";
            char buffer[1024];
            std::string uri;
            if (FILE* pipe = popen(command.c_str(), "r")) {
                while (fgets(buffer, sizeof buffer, pipe) != nullptr) {
                    uri += buffer;
                }
                if (pclose(pipe) != 0 || uri.empty()) {
                    throw std::runtime_error(
                        "working_dir upload failed (tools/curator_ray/upload_pkg.py); "
                        "use --mode local on a shared filesystem or --mode remote "
                        "with a pre-uploaded --working-dir-uri");
                }
            }
            while (!uri.empty() && (uri.back() == '\n' || uri.back() == '\r')) {
                uri.pop_back();
            }
            working_dir = uri;
            std::cerr << "curator-ray: uploaded working_dir " << working_dir << "\n";
        }

        // entrypoint runs inside the unpacked working_dir when packaged.
        std::ostringstream entrypoint;
        if (packaged) {
            entrypoint << "chmod +x " << shell_quote(cpp_in_job) << " && ";
        }
        entrypoint << "PYTHONPATH=" << shell_quote(dir_name(pkg_in_job)) << " "
                   << "python3 -m curator_ray "
                   << "--curator-cpp " << shell_quote(cpp_in_job) << " "
                   << "--input-dir " << shell_quote(input_dir) << " "
                   << "--output-dir " << shell_quote(output_dir) << " ";
        if (!files_per_partition.empty()) {
            entrypoint << "--files-per-partition " << shell_quote(files_per_partition) << " ";
        }
        if (!blocksize.empty()) {
            entrypoint << "--blocksize " << shell_quote(blocksize) << " ";
        }
        if (verbose) {
            entrypoint << "--verbose ";
        }
        entrypoint << "--";
        for (const auto& arg : pipeline) {
            entrypoint << " " << shell_quote(arg);
        }

        std::ostringstream payload;
        payload << "{\"entrypoint\": \"" << json_escape(entrypoint.str()) << "\"";
        // The Ray workers spawned by the job must also see the curator_ray package:
        // PYTHONPATH via runtime_env env_vars covers entrypoint and workers alike.
        std::string pythonpath = packaged ? "." : dir_name(pkg_dir);
        std::string merged_pythonpath = pythonpath;
        for (const auto& var : job_env) {
            if (var.first == "PYTHONPATH" && !var.second.empty()) {
                merged_pythonpath = pythonpath + ":" + var.second;
            }
        }
        payload << ", \"runtime_env\": {"
                << "\"env_vars\": {"
                << "\"PYTHONPATH\": \"" << json_escape(merged_pythonpath) << "\"";
        for (const auto& var : job_env) {
            if (var.first != "PYTHONPATH") {
                payload << ", \"" << json_escape(var.first) << "\": \""
                        << json_escape(var.second) << "\"";
            }
        }
        payload << "}";
        if (packaged) {
            payload << ", \"working_dir\": \"" << json_escape(working_dir) << "\"";
        }
        payload << "}";
        if (!submission_id.empty()) {
            payload << ", \"submission_id\": \"" << json_escape(submission_id) << "\"";
        }
        payload << "}";

        const auto auth_headers = [&]() {
            std::vector<std::pair<std::string, std::string>> headers;
            if (!token.empty()) {
                headers.emplace_back("x-ray-authorization", "Bearer " + token);
            }
            return headers;
        };

        HttpResponse created = http_request("POST", dashboard + "/api/jobs/",
                                            auth_headers(), payload.str(), 60);
        if (created.status / 100 != 2) {
            std::ostringstream error;
            error << "job submission failed (HTTP " << created.status << "): "
                  << created.body.substr(0, 500) << "\n"
                  << "(token auth required? use --token or `ray get-auth-token --generate`)";
            throw std::runtime_error(error.str());
        }
        const std::string job_id = json_find_string(created.body, "submission_id");
        if (job_id.empty()) {
            throw std::runtime_error("no submission_id in dashboard response: " +
                                     created.body.substr(0, 300));
        }
        std::cerr << "curator-ray: submitted job " << job_id << "\n";

        std::string status;
        for (;;) {
            sleep(2);
            const HttpResponse poll = http_request("GET", dashboard + "/api/jobs/" + job_id,
                                                   auth_headers(), "", 30);
            if (poll.status != 200) {
                throw std::runtime_error("status poll failed (HTTP " +
                                         std::to_string(poll.status) + ")");
            }
            status = json_find_string(poll.body, "status");
            if (status == "SUCCEEDED" || status == "FAILED" || status == "STOPPED") {
                break;
            }
            if (status.empty()) {
                throw std::runtime_error("no status in dashboard response: " +
                                         poll.body.substr(0, 300));
            }
        }

        if (status != "SUCCEEDED") {
            const HttpResponse logs = http_request(
                "GET", dashboard + "/api/jobs/" + job_id + "/logs", auth_headers(), "", 30);
            std::string text = json_find_string(logs.body, "logs");
            if (text.size() > 4000) {
                text = text.substr(text.size() - 4000);
            }
            std::cerr << "curator-ray: job " << job_id << " " << status
                      << ", last logs:\n" << text << "\n";
            return 1;
        }
        std::cerr << "curator-ray: job " << job_id << " SUCCEEDED\n";
        return 0;
    } catch (...) {
        if (!staging.empty()) {
            if (!keep_staging) {
                const std::string rm = "rm -rf " + shell_quote(staging) + " 2>/dev/null";
                std::system(rm.c_str());
            } else {
                std::cerr << "curator-ray: staging kept at " << staging << "\n";
            }
        }
        throw;
    }
}

}  // namespace

int main(int argc, char** argv) {
    try {
        return run(argc, argv);
    } catch (const std::exception& error) {
        std::cerr << "curator-ray: " << error.what() << '\n';
        return 2;
    }
}
