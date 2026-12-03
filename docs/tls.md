# TLS transport

Optional OpenSSL 3 user-space transport, enabled by RINFABRIC_ENABLE_TLS (default ON). TLS 1.3 minimum, mandatory local certificate/key and explicitly configured CA, mutual chain verification and exact DNS SAN peer identity on both sides. No CN or wildcard fallback. No plaintext fallback. Memory BIOs reuse the TCP deadline and avoid converting Windows SOCKET handles to int. No session resumption or early data is enabled. The caller must configure a new absolute deadline for each operation; errors poison the TLS stream. Destruction closes TCP without a graceful TLS shutdown; truncated incoming streams are errors.

Certificate issuance, revocation, rotation, multi-peer authorization, TLS shutdown, resource quotas and server admission control remain pending. There is no public GPU RPC listener. Test certificates are generated in the build directory and must never be deployed. Windows OpenSSL installation and cross-host interoperability require validation.
