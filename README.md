# RinFabric
A high-performance distributed GPU virtualization and compute fabric for transparent remote GPU access, AI training, and inference across networked machines.

## Distributed tensor collectives
The TLS client library provides borrowed rank-local tensor views and bounded host-mediated Broadcast, AllGather and FP32 AllReduce SUM. See [collective API and failure contract](docs/collective.md). This is not yet a native NCCL/PyTorch backend.
