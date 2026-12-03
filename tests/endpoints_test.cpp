// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/endpoints.hpp>
using namespace rinfabric;
int main(){
 auto e=parse_endpoints("192.168.1.2:7443@gpu-a.local;192.168.1.3:7443@gpu-b.local");
 if(!e||e->size()!=2||(*e)[1].peer!="gpu-b.local"||(*e)[0].port!=7443)return 1;
 for(auto bad:{"","127.0.0.1:0@a","127.0.0.1:65536@a","1.2.3.256:1@a","0.0.0.0:1@a","127.0.0.1:1@*.a","127.0.0.1:1@a;","127.0.0.1:1@a;127.0.0.1:1@b","127.00.0.1:1@a","host:1@a"})if(parse_endpoints(bad))return 2;
 return 0;
}
