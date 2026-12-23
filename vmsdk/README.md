# VMSDK++

Valkey Module SDK++ is a C++ library that provides common functionalities for
developing Valkey modules.

## Standalone Build and Testing

When building `vmsdk` standalone (outside the parent `valkey-search` CMake
project), use `build.sh`:

```bash
cd vmsdk

# Build Release and run all unit tests:
./build.sh --run-tests --test-errors-stdout

# Run unit tests under AddressSanitizer or ThreadSanitizer:
./build.sh --asan --run-tests --test-errors-stdout
./build.sh --tsan --run-tests --test-errors-stdout

# Build with GCC code coverage and generate HTML/Markdown reports:
./build.sh --coverage --run-tests --test-errors-stdout
./ci/generate_coverage_report.py \
  --html .build-release-coverage/coverage.html \
  --markdown .build-release-coverage/coverage.md
```
