# Memory capacity RPC

Feature bit 7 (128), opcode 31, empty request after OPEN. Successful response uses opcode 39 and status u32 followed by free bytes u64 and total bytes u64, big endian. Failure has status only. No sync or kernel capability is required. Server queries cuMemGetInfo_v2 on the context worker and clamps by the connection-local ledger. Physical capacity remains available via device discovery. The result is advisory and excludes no guarantees about fragmentation, driver JIT overhead or other sessions. Global admission and real hardware testing remain pending.
