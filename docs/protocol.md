# Wire header v1 (draft)

20 bytes, five unsigned 32-bit big-endian fields: magic 0x52464142 (RFAB), version 1, opcode (nonzero), request ID, payload length (0–16 MiB). The codec validates framing only; opcode dispatch, authentication, payload schema, streaming and negotiation are not implemented. Unknown opcodes must be rejected by the future dispatcher.
