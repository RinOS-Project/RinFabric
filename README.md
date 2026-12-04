# RinFabric
A high-performance distributed GPU virtualization and compute fabric for transparent remote GPU access, AI training, and inference across networked machines.

## Distributed tensor collectives
The TLS client library provides rank-local tensor views, topology-aware Broadcast/AllGather and FP32 SUM AllReduce/ReduceScatter. The CUDA proxy exposes the synchronous remote-context `rinfabricCollectiveV1` bridge in `rinfabric/proxy_collective.h`. See [collective API and failure contract](docs/collective.md). This is not yet a native NCCL/PyTorch backend.
