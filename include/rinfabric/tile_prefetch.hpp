// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <span>
#include <thread>
namespace rinfabric {
// Single reusable worker, at most one outstanding borrowed buffer.
// Only the owning phase thread calls start/wait/destructor. Load and
// Stop outlive this worker and all scheduled work. Stop is nonblocking.
template<class Load,class Stop> class TilePrefetch {
  Load& load_;
  const Stop& stop_;
  std::mutex mutex_;
  std::condition_variable wake_;
  enum class State {idle,queued,running,done};
  State state_=State::idle;
  bool stopping_=false,ok_=false;
  std::uint64_t offset_=0;
  std::size_t length_=0;
  std::span<std::uint8_t> buffer_{};
  std::thread worker_;
  void run(){
    std::unique_lock lock(mutex_);
    for(;;){
      wake_.wait(lock,[&]{return stopping_||state_==State::queued;});
      if(stopping_)return;
      const auto off=offset_;const auto length=length_;const auto buf=buffer_;
      state_=State::running;
      lock.unlock();
      bool ok=false;try{ok=load_(off,length,buf);}catch(...){}
      lock.lock();
      ok_=ok;state_=State::done;wake_.notify_all();
    }
  }
public:
  TilePrefetch(Load& load,const Stop& stop):load_(load),stop_(stop),worker_([this]{run();}){}
  TilePrefetch(const TilePrefetch&)=delete;
  TilePrefetch& operator=(const TilePrefetch&)=delete;
  bool start(std::uint64_t off,std::size_t length,std::span<std::uint8_t> buf){
    std::lock_guard lock(mutex_);
    if(stopping_||state_!=State::idle||!length||length>buf.size())return false;
    offset_=off;length_=length;buffer_=buf;state_=State::queued;
    wake_.notify_all();return true;
  }
  // Consume once; false means failure or no outstanding read.
  bool wait(){
    std::unique_lock lock(mutex_);
    if(state_==State::idle)return false;
    wake_.wait(lock,[&]{return state_==State::done;});
    const bool ok=ok_;state_=State::idle;buffer_={};return ok;
  }
  ~TilePrefetch(){
    bool cancel=false;
    {
      std::lock_guard lock(mutex_);
      // A queued task can be dropped; a running task must be signalled
      // and joined. A completed but unconsumed task needs no signal.
      cancel=state_==State::running;
      stopping_=true;wake_.notify_all();
    }
    if(cancel){try{stop_();}catch(...){}}
    worker_.join();
  }
};
}
