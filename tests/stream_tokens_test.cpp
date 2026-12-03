// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/stream_tokens.hpp>
#include <limits>
using namespace rinfabric;
int main(){
 if(first_object_token!=3)return 1;
 if(stream_token_kind(0)!=StreamTokenKind::implicit||stream_token_kind(1)!=StreamTokenKind::legacy||stream_token_kind(2)!=StreamTokenKind::per_thread)return 2;
 if(stream_token_kind(first_object_token)!=StreamTokenKind::explicit_object||stream_token_kind(std::numeric_limits<std::uintptr_t>::max())!=StreamTokenKind::explicit_object)return 3;
 return 0;
}
