// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/protocol.hpp>
using namespace rinfabric;
int main() {
  auto b=encode({1,42,max_payload}); if (!b) return 1;
  auto h=decode(*b); if (!h || h->opcode!=1 || h->request_id!=42 || h->payload_size!=max_payload) return 2;
  if ((*b)[0]!=0x52 || (*b)[3]!=0x42 || (*b)[15]!=42) return 3;
  if (encode({0,1,0}) || encode({1,1,max_payload+1})) return 4;
  if (decode(std::span<const std::uint8_t>(*b).first(19))) return 5;
  (*b)[7]=2; if (decode(*b)) return 6;
  (*b)[7]=1; (*b)[16]=0xff; if (decode(*b)) return 7;
  return 0;
}
