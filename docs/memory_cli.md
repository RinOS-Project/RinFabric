# Experimental LAN memory smoke tools

Build with TLS enabled (OpenSSL 3) and a C++23 compiler. Both hosts need the CA and their own leaf certificate/private key, with exact DNS SANs and appropriate clientAuth/serverAuth EKU. Never copy private keys between peers or use test credentials in deployment. On the GPU host, explicitly bind a LAN IPv4 address and choose an allowed GPU ordinal and byte budget. The server accepts one connection, closes its listener, requires mutual TLS and a matching configured peer name, and exits after CLOSE or error. This is a smoke tool, not a production daemon. A failed authentication consumes the single admission slot. Use a trusted LAN/firewall. No parallel sessions, certificate revocation, graceful TLS shutdown or global multi-process GPU quota.

Example commands (replace IP, paths and names with your own):
```
rinfabric-memory-server 192.168.1.10 7443 ca.pem server.pem server.key client.example 0 16777216
rinfabric-memory-client 192.168.1.10 7443 ca.pem client.pem client.key server.example 0
```
The client allocates two buffers, uploads a deterministic pattern, copies on the GPU, downloads and verifies all bytes, frees both and closes. Its budget requirement is slightly above 6 MiB. Frames are capped at 1 MiB, forcing chunking. Transfers are sequential with a shared absolute deadline. Partial progress is acknowledged bytes only; an uncertain failed chunk may have executed and is never retried automatically. No atomic multi-chunk writes. CUDA calls remain synchronous and noncancellable. No real hardware results are claimed.
