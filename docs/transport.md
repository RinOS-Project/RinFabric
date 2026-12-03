# Transport development

Raw TCP supports explicit numeric IPv4 bind/connect, ephemeral listener ports and nonblocking connect, accept, read and write using absolute steady-clock deadlines. Wildcard, multicast and broadcast addresses are rejected (directed broadcast is subject to OS routing). DNS and IPv6 are not implemented. The loopback helper uses the same public primitives. Each stream is intended for single-owner serialized I/O. A failed frame operation invalidates framing; discard that stream. Payload sizes are checked before allocation.

Raw TCP is not authenticated or encrypted. No GPU RPC listener or server executable is provided. Do not expose GPU operations until mutual authentication, authorization, quotas and TLS are implemented. Real LAN and Windows interoperability remain unverified.
