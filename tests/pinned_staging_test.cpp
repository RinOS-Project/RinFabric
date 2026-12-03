// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/pinned_staging.hpp>
#include <memory>
using namespace rinfabric;
int main(){
 PinnedBudget b;
 for(unsigned i=0;i<64;++i)if(!b.reserve())return 1;
 if(b.reserve()||b.used()!=PinnedBudget::limit)return 2;
 for(unsigned i=0;i<64;++i)b.release();
 PinnedStaging s(b);auto data=std::make_unique<std::uint8_t[]>(PinnedBudget::chunk);
 if(s.ensure([](void**){return false;})||b.used())return 3;
 if(!s.ensure([&](void** p){*p=data.get();return true;})||s.bytes().size()!=PinnedBudget::chunk)return 4;
 s.mark_uncertain();if(!s.bytes().empty()||s.close([](void*){return true;})||b.used()!=PinnedBudget::chunk)return 5;
 s.confirm_idle();if(!s.close([](void*){return true;})||b.used())return 6;
 if(s.ensure([&](void** p){*p=data.get();return false;})||b.used()!=PinnedBudget::chunk||!s.bytes().empty())return 7;
 s.confirm_idle();if(!s.close([](void*){return true;})||b.used())return 8;
 return 0;
}
