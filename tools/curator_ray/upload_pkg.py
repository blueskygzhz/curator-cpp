#!/usr/bin/env python3
"""Upload a directory as a Ray runtime_env working_dir package (gcs:// URI).

Used by the curator-ray C++ driver in `upload` mode; mirrors dashboard_sdk's
package upload without the SDK's token auto-attachment (the token is passed
explicitly from the C++ side).

Usage: upload_pkg.py <dashboard-url> <token|-> <dir>
Prints the gcs:// URI on stdout.
"""
import sys
import urllib.request

from ray._private.runtime_env.packaging import create_package, get_uri_for_directory


def main():
    dashboard, token, directory = sys.argv[1], sys.argv[2], sys.argv[3]
    uri = get_uri_for_directory(directory, include_gitignore=False)
    protocol, _, package_name = uri.partition("://")

    headers = {}
    if token != "-":
        headers["x-ray-authorization"] = "Bearer " + token

    import io
    import tempfile
    from pathlib import Path

    with tempfile.TemporaryDirectory() as tmp:
        package_file = Path(tmp) / package_name
        create_package(directory, package_file, include_gitignore=False,
                       include_parent_dir=False)
        request = urllib.request.Request(
            f"{dashboard}/api/packages/{protocol}/{package_name}",
            data=package_file.read_bytes(), headers=headers, method="PUT")
        with urllib.request.urlopen(request, timeout=300) as response:
            if response.status != 200:
                sys.exit(f"package upload failed: HTTP {response.status}")
    print(uri)


if __name__ == "__main__":
    main()
