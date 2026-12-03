// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/thread_streams.hpp>
using namespace rinfabric;
int main(){
 ThreadStreams a,b;
 if(a.reserve(0)||!a.reserve(1)||a.find(1)||a.reserve(1)||a.publish(1,0))return 1;
 if(!a.publish(1,11)||a.find(1)!=11||a.publish(1,12)||b.find(1))return 2;
 a.cancel(1);if(a.find(1)!=11)return 3;
 if(!a.reserve(2))return 4;a.cancel(2);if(!a.reserve(2)||!a.publish(2,22))return 5;
 for(std::uint64_t i=3;i<=ThreadStreams::limit;++i)if(!a.reserve(i)||!a.publish(i,i+100))return 6;
 if(a.reserve(1000))return 7;
 a.clear();if(a.find(1)||!a.reserve(1000)||!a.publish(1000,200))return 8;
 return 0;
}
