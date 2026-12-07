#include "curator/backends/local.h"
#include "../src/detail/md5.h"

#include <iostream>
#include <sstream>
#include <stdexcept>

namespace {

void check(bool passed, const char* message) {
    if (!passed) {
        throw std::runtime_error(message);
    }
}

void check_pipeline() {
    curator::LocalPipeline pipeline;
    pipeline.add_stage(std::unique_ptr<curator::Stage>(new curator::TextLengthFilter(2, 2)))
        .add_stage(std::unique_ptr<curator::Stage>(new curator::ExactDeduplication()));

    const std::string first = R"({"body":"\u4e2d\ud83d\ude42","meta":{"nested":[true,false,null,-0.1E+3,{}]},"id":9007199254740993})";
    const std::string last = R"({"body":"éa","id":3})";
    const std::string contents = " \t\r\n" + first + "\r\n" + R"({"b\u006fdy":"中🙂","id":2})" + "\n"
        + R"({"body":"a","id":4})" + "\n" + R"({"body":"abc","id":5})" + "\n" + last;

    for (int i = 0; i < 2; ++i) {
        std::istringstream input(contents);
        std::ostringstream output;
        const auto stats = pipeline.run(input, output, "body");
        check(stats.read == 5 && stats.written == 2, "unexpected pipeline counts");
        check(output.str() == first + "\n" + last + "\n", "wrong filter/first-record behavior or lost metadata");
    }

    std::istringstream empty("\n \t\n");
    std::ostringstream output;
    const auto stats = pipeline.run(empty, output);
    check(stats.read == 0 && stats.written == 0 && output.str().empty(), "blank input was not ignored");
}

void check_invalid_input() {
    const std::string lines[] = {
        "[]", R"({"text":null})", R"({"meta":{"text":"nested"}})",
        R"({"text":"a","t\u0065xt":"b"})", R"({"text":"ok","x":[1,]})",
        R"({"text":"ok"} {"text":"extra"})", R"({"text":"\uD800"})",
        "{\"text\":\"\xc0\xaf\"}", R"({"text":"ok","x":01})",
        R"({"text":"ok","x":1e+})", R"({"text":"\q"})",
        "{\"text\":\"ok\",\"x\":" + std::string(200, '[') + "0" + std::string(200, ']') + "}",
    };
    curator::LocalPipeline pipeline;
    for (const auto& line : lines) {
        const std::string valid = R"({"text":"valid"})";
        std::istringstream input(valid + "\n\n" + line + "\n");
        std::ostringstream output;
        bool rejected = false;
        try {
            pipeline.run(input, output);
        } catch (const std::runtime_error& error) {
            rejected = std::string(error.what()).find("JSONL line 3: byte ") == 0;
        }
        check(rejected, "invalid input was not diagnosed on line 3");
        check(output.str() == valid + "\n", "streaming output before a bad line was lost");
    }
}

void check_stream_failures() {
    curator::LocalPipeline pipeline;
    std::istringstream bad_input;
    std::ostringstream output;
    bad_input.setstate(std::ios::badbit | std::ios::eofbit);
    bool read_failed = false;
    try {
        pipeline.run(bad_input, output);
    } catch (const std::runtime_error&) {
        read_failed = true;
    }
    check(read_failed, "bad input state was silently ignored");

    std::istringstream input(R"({"text":"valid"})");
    output.setstate(std::ios::badbit);
    bool write_failed = false;
    try {
        pipeline.run(input, output);
    } catch (const std::runtime_error&) {
        write_failed = true;
    }
    check(write_failed, "bad output state was silently ignored");
}

void check_md5() {
    struct Vector {
        std::size_t size;
        curator::detail::Md5Digest digest;
    };
    const Vector vectors[] = {
        {0, {{0xd98c1dd4, 0x04b2008f, 0x980980e9, 0x7e42f8ec}}},
        {55, {{0xb67217ef, 0x22a1f9df, 0x95528535, 0x65dfd04a}}},
        {56, {{0xc78a0c3b, 0xb028f803, 0x70196c4c, 0x1872d106}}},
        {64, {{0xd4424801, 0x4971b580, 0x63034a5a, 0x67733f79}}},
        {65, {{0x5ea443c7, 0x956a2e0d, 0xda9a85cb, 0x358424e0}}},
        {120, {{0xccc0615f, 0x44ac4cad, 0x05f55fc7, 0x37e5f1e1}}},
    };
    for (const auto& vector : vectors) {
        check(curator::detail::md5(std::string(vector.size, 'a')) == vector.digest, "incorrect MD5 digest");
    }
}

}  // namespace

int main() {
    try {
        check_md5();
        check_pipeline();
        check_invalid_input();
        check_stream_failures();
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}
