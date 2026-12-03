# Architecture

RinFabric aims to expose local and remote compute devices through a user-space proxy. The client routes local operations to the installed vendor driver and remote operations to a server using a versioned protocol. The server owns native contexts, allocations and execution. Client-visible handles must be session-scoped opaque identifiers; raw pointers are never valid across hosts. CUDA virtual address and pointer arithmetic semantics need explicit design before CUDA compatibility is claimed.

Initial transport: TCP with authenticated encryption before accepting remote execution. Later transports: RDMA and QUIC. The control plane must negotiate versions and capabilities, enforce quotas and reject unknown operations. Disconnects invalidate remote handles and trigger cleanup. GPU execution cannot be retried blindly after uncertain delivery.

The current experimental code includes framed TCP/TLS, device discovery, memory and kernel RPC, smoke tools and a logical virtual address registry (see virtual_address.md). Native address collision avoidance and CUDA ABI exports are pending; no PyTorch integration or verified hardware execution exists yet. Separate VRAM pools are not a single coherent allocation. Linux kernel modules are optional and must have their own GPL-2.0-only licensing if added.
