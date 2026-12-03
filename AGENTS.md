# Development rules

- C++23 core; support Linux and Windows without requiring CUDA for core tests.
- Never claim remote CUDA compatibility without real end-to-end tests. Unsupported calls must fail explicitly.
- Keep wire formats versioned, bounded, endian-defined and independent of native pointers.
- Require authenticated sessions, resource quotas and isolation before exposing network execution.
- Keep Linux kernel code separately licensed GPL-2.0-only if introduced; user-space code Apache-2.0. Verify NVIDIA terms before distributing or implementing compatibility layers.
- Update TODO and tests with each implementation change.
