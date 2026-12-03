# Remote vector addition smoke test

Use the existing TLS certificate setup from memory_cli.md. Only run this on a dedicated trusted test host, with a trusted client identity and firewall. Arbitrary PTX execution is not sandboxed; the flag is not a restriction to the bundled vector kernel. Do not enable it for untrusted clients. Server-side kernel execution has no watchdog or hard time limit.

GPU host:
```
rinfabric-memory-server 192.168.1.10 7443 ca.pem server.pem server.key client.example 0 16777216 --trusted-kernel
```

Client:
```
rinfabric-memory-client 192.168.1.10 7443 ca.pem client.pem client.key server.example 0 --vector-add
```

Requires a driver exporting cuFuncGetParamInfo and accepting the bundled PTX. The client uploads two uint32 arrays, allocates the output, loads PTX, launches vector addition on an explicit stream, records and synchronizes an event, downloads the result and verifies all 65539 elements (including wraparound and a partial final block). Success is printed only after resource release and session close. Failure returns nonzero. No hardware run has yet been recorded.
