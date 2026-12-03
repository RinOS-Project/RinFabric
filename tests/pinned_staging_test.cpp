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
 PinnedSessionBudget first(b),second(b),third(b),fourth(b),fifth(b);
 for(auto* q:{&first,&second,&third,&fourth}){
   for(unsigned i=0;i<16;++i)if(!q->reserve())return 9;
   if(q->reserve()||q->used()!=PinnedSessionBudget::limit)return 10;
 }
 if(fifth.reserve()||fifth.used()||b.used()!=PinnedBudget::limit)return 11;
 first.release();
 if(!fifth.reserve()||b.used()!=PinnedBudget::limit)return 12;
 fifth.release();
 for(unsigned i=0;i<15;++i)first.release();
 for(auto* q:{&second,&third,&fourth})for(unsigned i=0;i<16;++i)q->release();
 if(b.used())return 13;
 PinnedStaging<PinnedSessionBudget> local(first);
 if(!local.ensure([&](void** p){*p=data.get();return true;}))return 14;
 if(first.used()!=PinnedBudget::chunk||b.used()!=PinnedBudget::chunk)return 15;
 local.mark_uncertain();
 if(local.close([](void*){return true;})||first.used()!=PinnedBudget::chunk)return 16;
 local.confirm_idle();
 if(!local.close([](void*){return true;})||first.used()||b.used())return 17;
 return 0;
}
