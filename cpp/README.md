# Fileflow C++ companion

A bounded in-memory upload-session state machine. It validates expected size (maximum 64 MiB), chunk size and sequential offsets, accepts an exact retry of the immediately previous chunk, and rejects writes after completion. It does not write files, calculate SHA-256, persist offsets, enforce owner identity or recover process crashes. The Python SQLite/filesystem implementation remains authoritative. Integrators must verify content hashes and authenticate owners before using any result; do not expose this class as an upload endpoint.

Build: `cmake -S cpp -B build && cmake --build build && ctest --test-dir build --output-on-failure`. Host-only test; no filesystem race or power-loss guarantee.
