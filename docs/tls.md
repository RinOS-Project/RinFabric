# TLS transport

Optional OpenSSL 3 user-space transport, enabled by RINFABRIC_ENABLE_TLS (default ON). TLS 1.3 minimum, mandatory local certificate/key and explicitly configured CA, mutual chain verification and exact DNS SAN peer identity on both sides. No CN or wildcard fallback. No plaintext fallback. Memory BIOs reuse the TCP deadline and avoid converting Windows SOCKET handles to int. No session resumption or early data is enabled. The caller must configure a new absolute deadline for each operation; errors poison the TLS stream. Destruction closes TCP without a graceful TLS shutdown; truncated incoming streams are errors.

Certificate issuance, revocation, rotation, multi-peer authorization, TLS shutdown, resource quotas and server admission control remain pending. There is no public GPU RPC listener. Test certificates are generated in the build directory and must never be deployed. Windows OpenSSL installation and cross-host interoperability require validation.


### Owner-safe transport cancellation

A shared IoCancellation token is attached before I/O. Other threads request it idempotently without accessing sockets or SSL objects. Cancellable select waits are sliced at up to 20 ms; normal streams preserve previous behavior. TLS checks cancellation before buffered SSL calls and marks the stream unusable. Cancellation returns IoStatus::error. CPU work, certificate loading and GPU/RPC callbacks are not interrupted. The owner remains responsible for destruction.
