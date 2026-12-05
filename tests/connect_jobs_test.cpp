// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/connect_jobs.hpp>
#include <thread>
#include <atomic>
using namespace rinfabric;
int main(){
  using Jobs=ConnectJobs<int,2>;Jobs jobs;
  std::promise<void> gate;auto ready=gate.get_future().share();
  const auto a=jobs.start([ready]{ready.wait();return 11;});
  const auto b=jobs.start([ready]{ready.wait();return 22;});
  int result=99;
  const bool initial=a&&b&&a!=b&&jobs.poll(a,result)==Jobs::Poll::pending&&result==99&&
    jobs.poll(0,result)==Jobs::Poll::missing&&!jobs.start([]{return 0;});
  gate.set_value();if(!initial)return 1;
  auto await=[&](auto id,int expected){
    auto end=std::chrono::steady_clock::now()+std::chrono::seconds(3);
    for(;;){
      auto state=jobs.poll(id,result);
      if(state==Jobs::Poll::ready)return result==expected;
      if(state!=Jobs::Poll::pending||std::chrono::steady_clock::now()>=end)return false;
      std::this_thread::yield();
    }
  };
  if(!await(a,11)||jobs.poll(a,result)!=Jobs::Poll::missing||!await(b,22))return 2;
  auto c=jobs.start([]{return -1;});if(c<=b||!await(c,-1))return 3;
  // Concurrent polling consumes the terminal result at most once.
  auto id=jobs.start([]{return 42;});std::atomic<unsigned> consumed{0};
  auto poll=[&]{
    int value=0;auto end=std::chrono::steady_clock::now()+std::chrono::seconds(3);
    while(std::chrono::steady_clock::now()<end){
      auto state=jobs.poll(id,value);
      if(state==Jobs::Poll::missing)return;
      if(state==Jobs::Poll::ready){if(value==42)++consumed;return;}
      std::this_thread::yield();
    }
  };
  std::thread first(poll),second(poll);first.join();second.join();
  if(consumed!=1)return 4;
  std::atomic<bool> cancelled{false};
  auto cancel_id=jobs.start([&]{
    auto end=std::chrono::steady_clock::now()+std::chrono::seconds(3);
    while(!cancelled.load()&&std::chrono::steady_clock::now()<end)std::this_thread::yield();
    return cancelled.load()?77:0;
  },[&]{cancelled.store(true);});
  if(!cancel_id||!jobs.cancel(cancel_id)||!await(cancel_id,77)||jobs.cancel(cancel_id))return 5;
  return 0;
}
