# fixed_oracle

Test-only generator for `tests/fixed_point_oracle.txt`. It runs the Rust `fixed` crate pinned to the
version cosmos-xenna uses (1.29.0) and prints one line per operation for a fixed-seed input stream.
The C++ test `tests/cosmos_xenna_fixed_test.cc` regenerates the same stream and compares.

Regenerate the committed fixture (300 iterations):

    cd tools/fixed_oracle && cargo run --release -- 300 > ../../tests/fixed_point_oracle.txt

The runtime does not use Rust; this directory is not part of the build.
