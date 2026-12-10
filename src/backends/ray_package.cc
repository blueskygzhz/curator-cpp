// Ray working_dir packages (ray/_private/runtime_env/packaging.py): the content hash that names
// a package and the zip archive that carries it. Plain POSIX and C++11; no Ray dependency.

#include "curator/backends/ray_package.h"

#include <dirent.h>
#include <sys/stat.h>
#include <time.h>

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <vector>

namespace curator {
namespace {

// SHA-1 (FIPS 180-4). Ray names packages with hashlib.sha1, so the digest has to be SHA-1.
class Sha1 {
public:
    Sha1() : h_{0x67452301u, 0xEFCDAB89u, 0x98BADCFEu, 0x10325476u, 0xC3D2E1F0u}, length_(0), used_(0) {}

    void update(const void* data, std::size_t size) {
        const unsigned char* bytes = static_cast<const unsigned char*>(data);
        length_ += size;
        while (size > 0) {
            const std::size_t take = std::min(size, sizeof block_ - used_);
            std::memcpy(block_ + used_, bytes, take);
            used_ += take;
            bytes += take;
            size -= take;
            if (used_ == sizeof block_) {
                transform(block_);
                used_ = 0;
            }
        }
    }

    std::string finish() {
        const std::uint64_t bits = length_ * 8;
        const unsigned char one = 0x80;
        update(&one, 1);
        const unsigned char zero = 0;
        while (used_ != 56) {
            update(&zero, 1);
        }
        unsigned char length[8];
        for (int i = 0; i < 8; ++i) {
            length[i] = static_cast<unsigned char>(bits >> (56 - 8 * i));
        }
        update(length, 8);
        std::string digest(20, '\0');
        for (int i = 0; i < 5; ++i) {
            for (int j = 0; j < 4; ++j) {
                digest[static_cast<std::size_t>(i * 4 + j)] = static_cast<char>(h_[i] >> (24 - 8 * j));
            }
        }
        return digest;
    }

private:
    static std::uint32_t rotl(std::uint32_t value, unsigned bits) {
        return (value << bits) | (value >> (32 - bits));
    }

    void transform(const unsigned char* block) {
        std::uint32_t w[80];
        for (int i = 0; i < 16; ++i) {
            w[i] = (static_cast<std::uint32_t>(block[4 * i]) << 24) |
                   (static_cast<std::uint32_t>(block[4 * i + 1]) << 16) |
                   (static_cast<std::uint32_t>(block[4 * i + 2]) << 8) |
                   static_cast<std::uint32_t>(block[4 * i + 3]);
        }
        for (int i = 16; i < 80; ++i) {
            w[i] = rotl(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
        }
        std::uint32_t a = h_[0], b = h_[1], c = h_[2], d = h_[3], e = h_[4];
        for (int i = 0; i < 80; ++i) {
            std::uint32_t f;
            std::uint32_t k;
            if (i < 20) {
                f = (b & c) | (~b & d);
                k = 0x5A827999u;
            } else if (i < 40) {
                f = b ^ c ^ d;
                k = 0x6ED9EBA1u;
            } else if (i < 60) {
                f = (b & c) | (b & d) | (c & d);
                k = 0x8F1BBCDCu;
            } else {
                f = b ^ c ^ d;
                k = 0xCA62C1D6u;
            }
            const std::uint32_t temp = rotl(a, 5) + f + e + k + w[i];
            e = d;
            d = c;
            c = rotl(b, 30);
            b = a;
            a = temp;
        }
        h_[0] += a;
        h_[1] += b;
        h_[2] += c;
        h_[3] += d;
        h_[4] += e;
    }

    std::uint32_t h_[5];
    std::uint64_t length_;
    unsigned char block_[64];
    std::size_t used_;
};

// One path of the package tree, in the order _dir_travel visits it.
struct Entry {
    std::string path;      // absolute path on disk
    std::string relative;  // "." for the root, else "a/b" (the name Ray hashes and zips)
    bool exists = false;   // stat() succeeded (a broken symlink exists only as a name)
    bool is_dir = false;   // follows symlinks, like Path.is_dir()
    bool is_file = false;  // regular file after following symlinks, like Path.is_file()
    struct stat info {};
};

std::string join(const std::string& dir, const std::string& name) {
    return dir.empty() || dir.back() == '/' ? dir + name : dir + "/" + name;
}

std::vector<std::string> sorted_names(const std::string& dir) {
    DIR* handle = opendir(dir.c_str());
    if (handle == nullptr) {
        throw std::runtime_error("cannot list " + dir + ": " + std::strerror(errno));
    }
    std::vector<std::string> names;
    while (dirent* entry = readdir(handle)) {
        const std::string name = entry->d_name;
        if (name != "." && name != "..") {
            names.push_back(name);
        }
    }
    closedir(handle);
    std::sort(names.begin(), names.end());
    return names;
}

// _dir_travel(): the root, then each child recursively (symlinked directories included, as in
// Ray's walk). Children are visited in name order, which does not change the hash (XOR).
void collect(const std::string& path, const std::string& relative, std::vector<Entry>* out) {
    Entry entry;
    entry.path = path;
    entry.relative = relative;
    if (stat(path.c_str(), &entry.info) == 0) {
        entry.exists = true;
        entry.is_dir = S_ISDIR(entry.info.st_mode);
        entry.is_file = S_ISREG(entry.info.st_mode);
    }
    out->push_back(entry);
    if (!entry.is_dir) {
        return;
    }
    const std::vector<std::string> names = sorted_names(path);
    for (const std::string& name : names) {
        if (name == ".rayignore") {
            throw std::runtime_error("cannot package " + path +
                                     ": .rayignore files are not supported by the C++ packager");
        }
    }
    for (const std::string& name : names) {
        const std::string child_relative = relative == "." ? name : relative + "/" + name;
        collect(join(path, name), child_relative, out);
    }
}

std::vector<Entry> package_tree(const std::string& directory) {
    struct stat info;
    if (stat(directory.c_str(), &info) != 0 || !S_ISDIR(info.st_mode)) {
        throw std::runtime_error("directory " + directory + " must be an existing directory");
    }
    std::vector<Entry> entries;
    collect(directory, ".", &entries);
    return entries;
}

// hashlib-independent digest of the contents Ray reads: an XOR over files and directories of
// SHA-1(relative path [+ file contents]), truncated to 8 bytes that start as b"0" * 8.
std::string directory_hash(const std::vector<Entry>& entries) {
    std::string hash(8, '0');
    for (const Entry& entry : entries) {
        Sha1 sha1;
        sha1.update(entry.relative.data(), entry.relative.size());
        if (entry.exists && !entry.is_dir) {
            std::ifstream in(entry.path.c_str(), std::ios::binary);
            if (in) {
                std::ostringstream content;
                content << in.rdbuf();
                const std::string bytes = content.str();
                sha1.update(bytes.data(), bytes.size());
            }
        }
        const std::string digest = sha1.finish();
        for (std::size_t i = 0; i < hash.size(); ++i) {
            hash[i] = static_cast<char>(hash[i] ^ digest[i]);
        }
    }
    return hash;
}

std::uint32_t crc32_of(const std::string& bytes) {
    static std::uint32_t table[256];
    static bool ready = false;
    if (!ready) {
        for (std::uint32_t n = 0; n < 256; ++n) {
            std::uint32_t c = n;
            for (int k = 0; k < 8; ++k) {
                c = (c & 1) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
            }
            table[n] = c;
        }
        ready = true;
    }
    std::uint32_t crc = 0xFFFFFFFFu;
    for (const char byte : bytes) {
        crc = table[(crc ^ static_cast<unsigned char>(byte)) & 0xFF] ^ (crc >> 8);
    }
    return crc ^ 0xFFFFFFFFu;
}

void put16(std::string* out, std::uint32_t value) {
    out->push_back(static_cast<char>(value & 0xFF));
    out->push_back(static_cast<char>((value >> 8) & 0xFF));
}

void put32(std::string* out, std::uint32_t value) {
    put16(out, value & 0xFFFF);
    put16(out, (value >> 16) & 0xFFFF);
}

// ZipInfo.from_file's timestamp: local time of the mtime, with years before 1980 clamped.
void dos_date_time(time_t mtime, std::uint32_t* date, std::uint32_t* time_field) {
    struct tm local;
    localtime_r(&mtime, &local);
    int year = local.tm_year + 1900;
    int month = local.tm_mon + 1;
    int day = local.tm_mday;
    int hour = local.tm_hour;
    int minute = local.tm_min;
    int second = local.tm_sec;
    if (year < 1980) {
        year = 1980;
        month = 1;
        day = 1;
        hour = minute = second = 0;
    }
    *date = static_cast<std::uint32_t>(((year - 1980) << 9) | (month << 5) | day);
    *time_field = static_cast<std::uint32_t>((hour << 11) | (minute << 5) | (second / 2));
}

struct ZipRecord {
    std::string name;
    std::string data;
    std::uint32_t crc = 0;
    std::uint32_t date = 0;
    std::uint32_t time_field = 0;
    std::uint32_t external_attr = 0;
    std::uint32_t offset = 0;
    bool utf8_name = false;
};

}  // namespace

std::string ray_package_uri_for_directory(const std::string& directory) {
    const std::vector<Entry> entries = package_tree(directory);
    std::string hash = directory_hash(entries);
    static const char kHex[] = "0123456789abcdef";
    std::string hex;
    for (const unsigned char byte : hash) {
        hex.push_back(kHex[byte >> 4]);
        hex.push_back(kHex[byte & 0xF]);
    }
    return "gcs://_ray_pkg_" + hex + ".zip";
}

std::string ray_package_zip(const std::string& directory) {
    const std::vector<Entry> entries = package_tree(directory);

    // _zip_files(): files and empty directories (the root is never an entry of its own).
    std::vector<ZipRecord> records;
    for (const Entry& entry : entries) {
        if (entry.relative == ".") {
            continue;
        }
        ZipRecord record;
        record.name = entry.relative;
        if (entry.is_dir) {
            const bool empty = sorted_names(entry.path).empty();
            if (!empty) {
                continue;
            }
            record.name += "/";
            record.external_attr = ((entry.info.st_mode & 0xFFFF) << 16) | 0x10;
        } else if (entry.is_file) {
            std::ifstream in(entry.path.c_str(), std::ios::binary);
            if (!in) {
                throw std::runtime_error("cannot read " + entry.path);
            }
            std::ostringstream content;
            content << in.rdbuf();
            record.data = content.str();
            record.external_attr = (entry.info.st_mode & 0xFFFF) << 16;
        } else {
            continue;  // neither a file nor an empty directory after following symlinks
        }
        record.crc = crc32_of(record.data);
        dos_date_time(entry.info.st_mtime, &record.date, &record.time_field);
        for (const unsigned char byte : record.name) {
            if (byte >= 0x80) {
                record.utf8_name = true;
            }
        }
        records.push_back(record);
    }
    if (records.size() > 0xFFFF) {
        throw std::runtime_error("package has too many entries for a zip without zip64");
    }

    std::string archive;
    for (ZipRecord& record : records) {
        if (archive.size() >= 0xFFFFFFFFu || record.data.size() >= 0xFFFFFFFFu) {
            throw std::runtime_error("package is too large for a zip without zip64");
        }
        record.offset = static_cast<std::uint32_t>(archive.size());
        const std::uint32_t flags = record.utf8_name ? 0x0800 : 0;
        // Local file header (stored: compressed size equals the size).
        put32(&archive, 0x04034b50u);
        put16(&archive, 20);
        put16(&archive, flags);
        put16(&archive, 0);
        put16(&archive, record.time_field);
        put16(&archive, record.date);
        put32(&archive, record.crc);
        put32(&archive, static_cast<std::uint32_t>(record.data.size()));
        put32(&archive, static_cast<std::uint32_t>(record.data.size()));
        put16(&archive, static_cast<std::uint32_t>(record.name.size()));
        put16(&archive, 0);
        archive += record.name;
        archive += record.data;
    }

    const std::uint32_t central_start = static_cast<std::uint32_t>(archive.size());
    for (const ZipRecord& record : records) {
        const std::uint32_t flags = record.utf8_name ? 0x0800 : 0;
        put32(&archive, 0x02014b50u);
        put16(&archive, (3 << 8) | 20);  // made by: Unix, spec 2.0
        put16(&archive, 20);
        put16(&archive, flags);
        put16(&archive, 0);
        put16(&archive, record.time_field);
        put16(&archive, record.date);
        put32(&archive, record.crc);
        put32(&archive, static_cast<std::uint32_t>(record.data.size()));
        put32(&archive, static_cast<std::uint32_t>(record.data.size()));
        put16(&archive, static_cast<std::uint32_t>(record.name.size()));
        put16(&archive, 0);  // extra
        put16(&archive, 0);  // comment
        put16(&archive, 0);  // disk
        put16(&archive, 0);  // internal attributes
        put32(&archive, record.external_attr);
        put32(&archive, record.offset);
        archive += record.name;
    }
    const std::uint32_t central_size = static_cast<std::uint32_t>(archive.size()) - central_start;
    put32(&archive, 0x06054b50u);
    put16(&archive, 0);
    put16(&archive, 0);
    put16(&archive, static_cast<std::uint32_t>(records.size()));
    put16(&archive, static_cast<std::uint32_t>(records.size()));
    put32(&archive, central_size);
    put32(&archive, central_start);
    put16(&archive, 0);  // comment length
    return archive;
}

}  // namespace curator
