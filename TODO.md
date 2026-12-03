# Roadmap

- [x] Repository layout and protocol framing scaffold.
- [x] Bounded frame codec and loopback TCP stream with I/O deadlines.
- [ ] Build and test on Ubuntu and Windows.
- [x] Numeric IPv4 TCP connect/listen with bounded setup deadlines and explicit bind address.
- [x] TLS 1.3 transport with mandatory mutual certificate and DNS SAN verification (implementation only).
- [ ] Execute TLS integration tests on Ubuntu and Windows; real LAN interoperability and IPv6.
- [ ] Certificate lifecycle, graceful TLS shutdown and multi-peer authorization.
- [ ] Session ownership, device enumeration, quotas and cleanup.
- [ ] CUDA backend: context, allocation, copies, streams/events and kernel launch.
- [ ] CUDA Driver API proxy: local/remote device routing, ABI versioning and symbol resolution.
- [ ] Remote module loading, pointer translation and error propagation.
- [ ] PyTorch integration: allocator, autograd, training and inference validation.
- [ ] CUDA Graph capture/replay, batching and asynchronous transfer.
- [ ] Multi-GPU model/pipeline parallelism; NCCL interoperability.
- [ ] RDMA and GPUDirect capability detection, fallback and benchmarks.
- [ ] NVML proxy; Windows packaging; optional kernel modules only when justified.
- [ ] HIP and Level Zero backends; security audit and license review.
