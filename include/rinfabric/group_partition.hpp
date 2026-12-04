// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <array>
#include <cstddef>
#include <future>
#include <span>
namespace rinfabric {
template<class Key,std::size_t Groups,std::size_t Operations> struct GroupPartition {
  struct Part {Key key{};std::array<std::size_t,Operations> indices{};std::size_t count=0;};
  std::array<Part,Groups> parts{};
  std::size_t count=0,total=0;
  bool add(Key key,std::size_t index){
    if(key==Key{}||total==Operations)return false;
    std::size_t i=0;for(;i<count;++i)if(parts[i].key==key)break;
    if(i==count){
      if(count==Groups)return false;
      parts[count++].key=key;
    }
    auto& part=parts[i];part.indices[part.count++]=index;++total;return true;
  }
};
template<class T> bool distinct_group_contexts(std::span<const T> contexts){
  for(std::size_t i=0;i<contexts.size();++i){
    if(contexts[i]==T{})return false;
    for(std::size_t j=0;j<i;++j)if(contexts[i]==contexts[j])return false;
  }
  return true;
}
// Start gate makes thread creation failure a pre-admission failure:
// no worker can invoke execute until every worker exists. Caller
// owns all referenced state until this function has joined all jobs.
// Execute must return a result and must not throw.
template<class Result,std::size_t Limit,class Execute>
bool run_group_workers(std::size_t count,Execute&& execute,std::array<Result,Limit>& results){
  if(!count||count>Limit)return false;
  std::promise<bool> start;
  auto ready=start.get_future().share();
  std::array<std::future<Result>,Limit> jobs{};
  try{
    for(std::size_t i=0;i<count;++i)
      jobs[i]=std::async(std::launch::async,[&,i,ready]{return ready.get()?execute(i):Result{};});
  }catch(...){
    start.set_value(false);
    for(auto& job:jobs)if(job.valid())job.wait();
    return false;
  }
  start.set_value(true);
  for(std::size_t i=0;i<count;++i)results[i]=jobs[i].get();
  return true;
}
}
