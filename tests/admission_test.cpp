// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/admission.hpp>
#include <thread>
#include <atomic>
using namespace rinfabric;
int main(){
 Admission a(3,100,8);
 {auto x=a.acquire(60,4);if(!x||a.acquire(41,1)||a.acquire(1,5))return 1;
 auto y=a.acquire(40,4);if(!y||a.acquire(1,1))return 2;}
 {auto x=a.acquire(100,8);if(!x)return 3;}
 Admission b(1,100,8);auto x=b.acquire(10,1);if(!x||b.acquire(10,1))return 4;
 std::atomic<bool> denied{false};std::thread t([&]{denied=!b.acquire(10,1);});t.join();
 if(!denied)return 5;x.reset();if(!b.acquire(10,1))return 6;
 return 0;
}
