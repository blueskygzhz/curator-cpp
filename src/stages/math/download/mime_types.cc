#include "curator/stages/math/download/mime_types.h"

#include <set>

namespace curator {
namespace {
const std::set<std::string> text_mime_types_data = {
    "application/mathematica",
    "application/mbox",
    "application/postscript",
    "application/x-elc",
    "application/x-matlab-data",
    "application/x-sas",
    "application/x-sh",
    "application/x-subrip",
    "application/x-tex",
    "application/x-tika-msoffice",
    "message/news",
    "message/rfc822",
    "text/plain",
    "text/troff",
    "text/vtt",
    "text/x-assembly",
    "text/x-basic",
    "text/x-c++src",
    "text/x-cgi",
    "text/x-chdr",
    "text/x-common-lisp",
    "text/x-csrc",
    "text/x-diff",
    "text/x-expect",
    "text/x-fortran",
    "text/x-haskell",
    "text/x-log",
    "text/x-matlab",
    "text/x-ml",
    "text/x-objcsrc",
    "text/x-pascal",
    "text/x-perl",
    "text/x-python",
    "text/x-rsrc",
    "text/x-rst",
    "text/x-ruby",
    "text/x-verilog",
    "text/x-web-markdown",
};
const std::set<std::string> html_mime_types_data = {
    "application/atom+xml",
    "application/rdf+xml",
    "application/rss+xml",
    "application/x-bibtex-text-file",
    "application/xhtml+xml",
    "application/xml",
    "image/svg+xml",
    "message/x-emlx",
    "text/asp",
    "text/html",
    "text/x-coldfusion",
    "text/x-jsp",
    "text/x-php",
};
const std::set<std::string> text_magic_types_data = {
    "application/postscript",
    "application/x-matlab-data",
    "message/news",
    "message/rfc822",
    "text/plain",
    "text/texmacs",
    "text/x-Algol68",
    "text/x-diff",
    "text/x-fortran",
    "text/x-java",
    "text/x-lisp",
    "text/x-perl",
    "text/x-shellscript",
};
const std::set<std::string> html_magic_types_data = {
    "application/octet-stream",
    "application/x-appleworks3",
    "application/x-bytecode.python",
    "application/x-setupscript",
    "application/x-wine-extension-ini",
    "image/svg+xml",
    "text/csv",
    "text/html",
    "text/x-c",
    "text/x-c++",
    "text/x-forth",
    "text/x-objective-c",
    "text/x-php",
    "text/x-ruby",
    "text/x-script.python",
    "text/x-tex",
    "text/xml",
};
}  // namespace

const std::set<std::string>& text_mime_types() {
    return text_mime_types_data;
}

const std::set<std::string>& html_mime_types() {
    return html_mime_types_data;
}

const std::set<std::string>& text_magic_types() {
    return text_magic_types_data;
}

const std::set<std::string>& html_magic_types() {
    return html_magic_types_data;
}

}  // namespace curator
