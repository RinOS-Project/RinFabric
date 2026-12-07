// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/memory.hpp>
#include <rinfabric/bounded_kernel.hpp>
#include <rinfabric/ptx_footprint.hpp>
#include <string>
#include <array>
#include <algorithm>
#include <vector>
#include <cstring>
#include <cstdio>
#include <cmath>
#include <limits>
using namespace rinfabric;
struct Fake final:MemoryBackend{
  std::array<std::uint8_t,128> data{};unsigned& frees;bool fail=false;DeviceAddress next=1;
  explicit Fake(unsigned& f):frees(f){}
  bool ordered_supported=false,ordered_free_fail=false,ordered_peer_allowed=false;
  unsigned pool_probes=0;
  bool saw_ordered_dst=false,saw_ordered_src=false;
  MemoryStatus authorize_ordered_peer(const MemoryBackend&,bool dst,bool src)override{
    ++pool_probes;saw_ordered_dst=dst;saw_ordered_src=src;
    return ordered_peer_allowed?MemoryStatus::ok:MemoryStatus::unavailable;
  }
  MemoryStatus ordered_alloc_status=MemoryStatus::ok;
  unsigned ordered_allocs=0,ordered_frees=0;
  bool ordered_allocator_supported()const noexcept override{return ordered_supported;}
  MemoryStatus allocate_ordered(std::size_t n,DeviceAddress& p)override{++ordered_allocs;if(ordered_alloc_status!=MemoryStatus::ok)return ordered_alloc_status;return allocate(n,p);}
  MemoryStatus free_ordered(DeviceAddress p)override{++ordered_frees;return ordered_free_fail?MemoryStatus::driver_error:free(p);}
  MemoryStatus load_ptx(std::string_view,NativeObject& out)override{out=99;return MemoryStatus::ok;}
  MemoryStatus unload_module(NativeObject)override{return MemoryStatus::ok;}
  unsigned launches=0;bool launch_fail=false;
  MemoryStatus get_function(NativeObject,std::string_view,NativeObject& out)override{out=101;return MemoryStatus::ok;}
  MemoryStatus launch(NativeObject,NativeObject,LaunchShape,std::span<const KernelArg>)override{++launches;return launch_fail?MemoryStatus::driver_error:MemoryStatus::ok;}
  MemoryStatus record(NativeObject,NativeObject)override{return MemoryStatus::ok;}
  MemoryStatus wait_event(NativeObject,NativeObject)override{return MemoryStatus::ok;}
  bool ipc_enabled=false,fence_fail=false;unsigned ipc_calls=0;
  bool gdr_enabled=false,scoped=false;unsigned gdr_flushes=0,gdr_releases=0,gdr_allocations=0,scoped_copies=0,context_fences=0;
  bool scoped_peer_supported()const noexcept override{return scoped;}
  bool host_fail=false;unsigned host_up=0,host_down=0,legacy_up=0,legacy_down=0;
  MemoryStatus peer_upload_completed(DeviceAddress d,std::span<const std::uint8_t> b)override{if(!scoped)return MemoryStatus::unavailable;++host_up;if(host_fail)return MemoryStatus::driver_error;std::copy(b.begin(),b.end(),data.begin()+d);return MemoryStatus::ok;}
  MemoryStatus peer_download_completed(DeviceAddress s,std::span<std::uint8_t> b)override{if(!scoped)return MemoryStatus::unavailable;++host_down;if(host_fail)return MemoryStatus::driver_error;std::copy_n(data.begin()+s,b.size(),b.begin());return MemoryStatus::ok;}
  bool native_peer_stream_supported()const noexcept override{return scoped;}
  bool peer_fail=false;unsigned native_copies=0;
  MemoryStatus copy_peer_completed(const MemoryBackend& source,DeviceAddress d,DeviceAddress s,std::size_t n)override{
    auto* other=dynamic_cast<const Fake*>(&source);if(!scoped||!other)return MemoryStatus::unavailable;
    ++native_copies;if(peer_fail)return MemoryStatus::driver_error;
    std::copy_n(other->data.begin()+s,n,data.begin()+d);return MemoryStatus::ok;
  }
  bool scoped_fail=false;unsigned scoped_adds=0,legacy_adds=0;
  MemoryStatus peer_copy_completed(DeviceAddress d,DeviceAddress s,std::size_t n)override{if(!scoped)return MemoryStatus::unavailable;++scoped_copies;if(scoped_fail)return MemoryStatus::driver_error;return copy(d,s,n);}
  unsigned narrow_calls=0;
  MemoryStatus prepare_narrow_reduce()override{return MemoryStatus::ok;}
  MemoryStatus narrow_reduce(NarrowReduce,DeviceAddress,DeviceAddress,std::size_t)override{++narrow_calls;return MemoryStatus::ok;}
  unsigned integer_avg_calls=0;
  MemoryStatus prepare_integer_average()override{return MemoryStatus::ok;}
  MemoryStatus integer_average(IntegerAverage op,DeviceAddress d,DeviceAddress s,std::size_t n,unsigned divisor)override{
    ++integer_avg_calls;const auto w=integer_average_width(op),phase=integer_average_phase(op);
    auto load=[&](DeviceAddress at,unsigned width){std::uint64_t x=0;for(unsigned j=0;j<width;++j)x|=std::uint64_t(data[at+j])<<(8*j);return x;};
    auto store=[&](DeviceAddress at,unsigned width,std::uint64_t x){for(unsigned j=0;j<width;++j)data[at+j]=static_cast<std::uint8_t>(x>>(8*j));};
    for(std::size_t i=0;i<n;++i){
      if(op==IntegerAverage::merge){auto a=load(d+i*16,8),b=load(s+i*16,8),lo=a+b;store(d+i*16,8,lo);store(d+i*16+8,8,load(d+i*16+8,8)+load(s+i*16+8,8)+(lo<a));}
      else if(phase==2){auto lo=load(s+i*16,8),hi=load(s+i*16+8,8);bool neg=integer_average_signed(op)&&(hi>>63);
        if(neg){lo=~lo+1;hi=~hi+(lo==0);}
        auto upper=(hi<<32)|(lo>>32),lower=((upper%divisor)<<32)|(lo&0xffffffffu);
        auto q=((upper/divisor)<<32)|(lower/divisor);store(d+i*w,w,neg?0-q:q);
      }else{auto lo=load(s+i*w,w);bool neg=integer_average_signed(op)&&(lo&(std::uint64_t{1}<<(8*w-1)));
        if(neg&&w<8)lo|=~(std::numeric_limits<std::uint64_t>::max()>>(64-8*w));
        auto hi=neg?std::numeric_limits<std::uint64_t>::max():0;
        if(phase==1){auto prior=load(d+i*16,8);lo+=prior;hi+=load(d+i*16+8,8)+(lo<prior);}
        store(d+i*16,8,lo);store(d+i*16+8,8,hi);
      }
    }return MemoryStatus::ok;
  }
  unsigned integer_calls=0;
  MemoryStatus prepare_integer_reduce()override{return MemoryStatus::ok;}
  MemoryStatus reduce_integer(IntegerReduce op,DeviceAddress d,DeviceAddress s,std::size_t n)override{
    ++integer_calls;const auto w=integer_reduce_width(op),red=integer_reduce_operation(op);const auto sign=integer_reduce_signed(op)?std::uint64_t{1}<<(w*8-1):0;
    for(std::size_t i=0;i<n;i+=w){std::uint64_t a=0,b=0;for(unsigned j=0;j<w;++j){a|=std::uint64_t(data[d+i+j])<<(8*j);b|=std::uint64_t(data[s+i+j])<<(8*j);}auto z=red==0?a+b:red==1?a*b:red==2?((a^sign)<(b^sign)?b:a):((a^sign)>(b^sign)?b:a);for(unsigned j=0;j<w;++j)data[d+i+j]=static_cast<std::uint8_t>(z>>(8*j));}return MemoryStatus::ok;
  }
  unsigned arithmetic_calls=0;
  MemoryStatus prepare_arithmetic()override{return MemoryStatus::ok;}
  MemoryStatus reduce_arithmetic(NativeArithmetic op,DeviceAddress d,DeviceAddress s,std::size_t n,unsigned divisor)override{
    ++arithmetic_calls;auto apply=[&]<class F>(){for(std::size_t i=0;i<n;i+=sizeof(F)){F x,y;std::memcpy(&x,data.data()+d+i,sizeof(F));if(arithmetic_divide(op))x/=static_cast<F>(divisor);else{std::memcpy(&y,data.data()+s+i,sizeof(F));x*=y;}std::memcpy(data.data()+d+i,&x,sizeof(F));}return MemoryStatus::ok;};
    return arithmetic_width(op)==8?apply.template operator()<double>():apply.template operator()<float>();
  }
  unsigned extrema_calls=0;
  MemoryStatus prepare_extrema()override{return MemoryStatus::ok;}
  MemoryStatus reduce_extrema(NativeExtrema op,DeviceAddress d,DeviceAddress s,std::size_t n)override{
    ++extrema_calls;
    auto apply=[&]<class F>(){for(std::size_t i=0;i<n;i+=sizeof(F)){F x,y;std::memcpy(&x,data.data()+d+i,sizeof(F));std::memcpy(&y,data.data()+s+i,sizeof(F));
      const bool minimum=(static_cast<unsigned>(op)&1)!=0;F z=std::isnan(x)?y:std::isnan(y)?x:x==0&&y==0?((minimum?(std::signbit(x)||std::signbit(y)):(std::signbit(x)&&std::signbit(y)))?-F{0}:F{0}):minimum?(x<y?x:y):(x>y?x:y);std::memcpy(data.data()+d+i,&z,sizeof(F));}return MemoryStatus::ok;};
    return extrema_width(op)==8?apply.template operator()<double>():apply.template operator()<float>();
  }
  unsigned f64_calls=0;MemoryStatus f64_prepare=MemoryStatus::ok;bool f64_fail=false;
  MemoryStatus prepare_reduce_f64()override{return f64_prepare;}
  MemoryStatus reduce_add_f64(DeviceAddress d,DeviceAddress s,std::size_t n)override{
    ++f64_calls;if(f64_fail)return MemoryStatus::driver_error;
    for(std::size_t i=0;i<n;i+=8){double x,y;std::memcpy(&x,data.data()+d+i,8);std::memcpy(&y,data.data()+s+i,8);x+=y;std::memcpy(data.data()+d+i,&x,8);}return MemoryStatus::ok;
  }
  MemoryStatus prepare_reduce_f32()override{return MemoryStatus::ok;}
  MemoryStatus add(DeviceAddress d,DeviceAddress s,std::size_t n){for(std::size_t i=0;i<n;i+=4){float x,y;std::memcpy(&x,data.data()+d+i,4);std::memcpy(&y,data.data()+s+i,4);x+=y;std::memcpy(data.data()+d+i,&x,4);}return MemoryStatus::ok;}
  MemoryStatus reduce_add_f32(DeviceAddress d,DeviceAddress s,std::size_t n)override{++legacy_adds;return add(d,s,n);}
  MemoryStatus reduce_add_f32_completed(DeviceAddress d,DeviceAddress s,std::size_t n)override{if(!scoped)return MemoryStatus::unavailable;++scoped_adds;if(scoped_fail)return MemoryStatus::driver_error;return add(d,s,n);}
  bool unique_sync=false;NativeObject next_sync=1;
  unsigned stream_queries=0;std::array<MemoryStatus,16> query_results{};bool query_enabled=false;
  MemoryStatus create_sync(SyncKind,NativeObject& o)override{o=unique_sync?next_sync++:1;return MemoryStatus::ok;}
  MemoryStatus query(SyncKind k,NativeObject o)override{
    if(!query_enabled||k!=SyncKind::stream)return MemoryStatus::unavailable;
    ++stream_queries;return o<query_results.size()?query_results[o]:MemoryStatus::invalid;
  }
  MemoryStatus destroy_sync(SyncKind,NativeObject)override{return MemoryStatus::ok;}
  MemoryStatus synchronize(SyncKind,NativeObject)override{return MemoryStatus::ok;}
  MemoryStatus copy_async(DeviceAddress d,DeviceAddress s,std::size_t n,NativeObject)override{return copy(d,s,n);}
  bool gdr_supported()const noexcept override{return gdr_enabled;}
  bool aead_valid=true;unsigned aead_calls=0;
  MemoryStatus prepare_gdr_aead()override{return MemoryStatus::ok;}
  MemoryStatus validate_gdr_aead(DeviceAddress,std::size_t)override{return MemoryStatus::ok;}
  MemoryStatus gdr_aead(DeviceAddress,std::size_t,std::size_t,std::span<const std::uint8_t>,std::span<const std::uint8_t>,bool)override{++aead_calls;return aead_valid?MemoryStatus::ok:MemoryStatus::invalid;}
  MemoryStatus gdr_allocate(GdrRegion& r)override{++gdr_allocations;r.address=64;r.capacity=gdr_scratch_bytes;r.fd=0;return MemoryStatus::ok;}
  MemoryStatus gdr_flush()override{++gdr_flushes;return MemoryStatus::ok;}
  MemoryStatus gdr_release(GdrRegion& r)override{++gdr_releases;r.address=0;r.capacity=0;r.fd=-1;return MemoryStatus::ok;}
  MemoryStatus export_result=MemoryStatus::unavailable,import_result=MemoryStatus::unavailable;
  bool ipc_supported()const noexcept override{return ipc_enabled;}
  MemoryStatus synchronize_context()override{++context_fences;return fence_fail?MemoryStatus::driver_error:MemoryStatus::ok;}
  MemoryStatus ipc_export(DeviceAddress,std::size_t,int&)override{++ipc_calls;return export_result;}
  MemoryStatus ipc_import(DeviceAddress,std::size_t,int)override{++ipc_calls;return import_result;}
  MemoryStatus allocate(std::size_t n,DeviceAddress& p)override{if(fail)return MemoryStatus::driver_error;p=next;next+=n;return MemoryStatus::ok;}
  MemoryStatus free(DeviceAddress)override{++frees;return MemoryStatus::ok;}
  MemoryStatus upload(DeviceAddress p,std::span<const std::uint8_t> b)override{++legacy_up;std::copy(b.begin(),b.end(),data.begin()+p);return MemoryStatus::ok;}
  MemoryStatus download(DeviceAddress p,std::span<std::uint8_t> b)override{++legacy_down;std::copy_n(data.begin()+p,b.size(),b.begin());return MemoryStatus::ok;}
  MemoryStatus copy(DeviceAddress d,DeviceAddress s,std::size_t n)override{std::copy_n(data.begin()+s,n,data.begin()+d);return MemoryStatus::ok;}
};
static int run_memory_test(){
  unsigned frees=0;
  {
    unsigned local_frees=0;auto f=std::make_unique<Fake>(local_frees);auto* raw=f.get();raw->next=16;
    auto owner=std::make_unique<MemorySession>(std::move(f),64,4);auto& m=*owner;
    auto wide=m.allocate(16),small=m.allocate(8),out=m.allocate(8);
    if(wide.status!=MemoryStatus::ok||small.status!=MemoryStatus::ok||out.status!=MemoryStatus::ok)return 256;
    auto check=[&](unsigned type,std::uint64_t first,std::uint64_t second,std::uint64_t expected,unsigned ranks){
      auto init=static_cast<IntegerAverage>(type*3),add=static_cast<IntegerAverage>(type*3+1),finish=static_cast<IntegerAverage>(type*3+2);const auto w=integer_average_width(init);
      auto upload=[&](std::uint64_t x){std::array<std::uint8_t,8> v{};for(unsigned i=0;i<w;++i)v[i]=static_cast<std::uint8_t>(x>>(8*i));return m.upload(small.handle,0,std::span(v).first(w));};
      if(upload(first)!=MemoryStatus::ok||m.integer_average(init,wide.handle,0,small.handle,0,1,0)!=MemoryStatus::ok||upload(second)!=MemoryStatus::ok)return false;
      for(unsigned i=1;i<ranks;++i)if(m.integer_average(add,wide.handle,0,small.handle,0,1,0)!=MemoryStatus::ok)return false;
      std::array<std::uint8_t,8> result{};if(m.integer_average(finish,out.handle,0,wide.handle,0,1,ranks)!=MemoryStatus::ok||m.download(out.handle,0,std::span(result).first(w))!=MemoryStatus::ok)return false;
      for(unsigned i=0;i<w;++i)if(result[i]!=static_cast<std::uint8_t>(expected>>(8*i)))return false;return true;
    };
    if(!check(0,0xff,0xfe,0xff,2)||!check(1,255,255,255,64)||!check(2,0x80000000,0x7fffffff,0,2)||
       !check(3,0xffffffff,0xffffffff,0xffffffff,64)||!check(4,0x8000000000000000ull,0x7fffffffffffffffull,0,2)||
       !check(4,0x8000000000000000ull,0x8000000000000000ull,0x8000000000000000ull,64)||
       !check(5,0xffffffffffffffffull,0xffffffffffffffffull,0xffffffffffffffffull,64))return 257;
    // Merge independently accumulated wide sums, including a low-limb carry.
    auto other=m.allocate(16);if(other.status!=MemoryStatus::ok)return 259;
    std::array<std::uint8_t,8> max{};max.fill(255);
    if(m.upload(small.handle,0,max)!=MemoryStatus::ok||
       m.integer_average(IntegerAverage::u64_init,wide.handle,0,small.handle,0,1,0)!=MemoryStatus::ok||
       m.integer_average(IntegerAverage::u64_init,other.handle,0,small.handle,0,1,0)!=MemoryStatus::ok||
       m.integer_average(IntegerAverage::merge,wide.handle,0,other.handle,0,1,0)!=MemoryStatus::ok||
       m.integer_average(IntegerAverage::u64_finish,out.handle,0,wide.handle,0,1,2)!=MemoryStatus::ok)return 260;
    std::array<std::uint8_t,8> merged{};if(m.download(out.handle,0,merged)!=MemoryStatus::ok||merged!=max)return 261;
    const auto calls=raw->integer_avg_calls;
    if(m.integer_average(IntegerAverage::i64_finish,out.handle,0,wide.handle,0,1,0)!=MemoryStatus::invalid||
       m.integer_average(IntegerAverage::i64_finish,out.handle,0,wide.handle,0,1,65)!=MemoryStatus::invalid||
       m.integer_average(IntegerAverage::i64_init,wide.handle,0,small.handle,0,1,1)!=MemoryStatus::invalid||
       m.integer_average(IntegerAverage::i64_add,wide.handle,1,small.handle,0,1,0)!=MemoryStatus::invalid||
       m.integer_average(IntegerAverage::i64_init,wide.handle,0,wide.handle,8,1,0)!=MemoryStatus::invalid||m.integer_average(IntegerAverage::merge,wide.handle,0,other.handle,0,1,2)!=MemoryStatus::invalid||
       m.integer_average(IntegerAverage::merge,wide.handle,0,wide.handle,0,1,0)!=MemoryStatus::invalid||raw->integer_avg_calls!=calls)return 258;
  }
  {
    unsigned local_frees=0;auto f=std::make_unique<Fake>(local_frees);auto* raw=f.get();raw->next=8;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),64,4);auto& m=*m_owner;auto a=m.allocate(24),b=m.allocate(24);
    if(a.status!=MemoryStatus::ok||b.status!=MemoryStatus::ok)return 252;
    for(unsigned mode=0;mode<24;++mode){
      const auto op=static_cast<IntegerReduce>(mode);const auto w=integer_reduce_width(op),red=integer_reduce_operation(op);
      const auto mask=std::numeric_limits<std::uint64_t>::max()>>(64-8*w);
      const auto high=std::uint64_t{1}<<(8*w-1);
      std::array<std::uint8_t,8> x{},y{},z{};for(unsigned j=0;j<w;++j){x[j]=static_cast<std::uint8_t>(mask>>(8*j));y[j]=static_cast<std::uint8_t>(2u>>(j<4?8*j:0));if(j>=4)y[j]=0;}
      const auto expected=red==0?1u:red==1?mask-1:red==2?(integer_reduce_signed(op)?2:mask):(integer_reduce_signed(op)?mask:2);
      if(m.upload(a.handle,0,std::span(x).first(w))!=MemoryStatus::ok||m.upload(b.handle,0,std::span(y).first(w))!=MemoryStatus::ok||
         m.reduce_integer(op,a.handle,0,b.handle,0,w)!=MemoryStatus::ok||m.download(a.handle,0,std::span(z).first(w))!=MemoryStatus::ok)return 253;
      for(unsigned j=0;j<w;++j)if(z[j]!=static_cast<std::uint8_t>(expected>>(8*j)))return 254;
      (void)high;
    }
    if(raw->integer_calls!=24||m.reduce_integer(static_cast<IntegerReduce>(24),a.handle,0,b.handle,0,8)!=MemoryStatus::invalid||
       m.reduce_integer(IntegerReduce::i64_sum,a.handle,1,b.handle,0,8)!=MemoryStatus::invalid||
       m.reduce_integer(IntegerReduce::u8_prod,a.handle,0,a.handle,1,8)!=MemoryStatus::invalid||raw->integer_calls!=24)return 255;
  }
  {
    unsigned local_frees=0;auto f=std::make_unique<Fake>(local_frees);auto* raw=f.get();raw->next=8;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),64,4);auto& m=*m_owner;auto a=m.allocate(24),b=m.allocate(24);
    if(a.status!=MemoryStatus::ok||b.status!=MemoryStatus::ok)return 246;
    auto check=[&]<class F>(NativeArithmetic product,NativeArithmetic divide){
      const std::array<F,3> x{F{7},F{-6},-F{0}},y{F{3},F{2},F{2}};std::array<F,3> z{};
      if(m.upload(a.handle,0,{reinterpret_cast<const std::uint8_t*>(x.data()),sizeof(x)})!=MemoryStatus::ok||
         m.upload(b.handle,0,{reinterpret_cast<const std::uint8_t*>(y.data()),sizeof(y)})!=MemoryStatus::ok||
         m.reduce_arithmetic(product,a.handle,0,b.handle,0,sizeof(x),0)!=MemoryStatus::ok||
         m.reduce_arithmetic(divide,a.handle,0,0,0,sizeof(x),3)!=MemoryStatus::ok||
         m.download(a.handle,0,{reinterpret_cast<std::uint8_t*>(z.data()),sizeof(z)})!=MemoryStatus::ok)return false;
      return z[0]==7&&z[1]==-4&&z[2]==0&&std::signbit(z[2]);
    };
    if(!check.template operator()<float>(NativeArithmetic::f32_product,NativeArithmetic::f32_divide)||
       !check.template operator()<double>(NativeArithmetic::f64_product,NativeArithmetic::f64_divide)||raw->arithmetic_calls!=4)return 247;
    if(m.reduce_arithmetic(NativeArithmetic::f64_divide,a.handle,0,0,0,8,0)!=MemoryStatus::invalid||
       m.reduce_arithmetic(NativeArithmetic::f64_divide,a.handle,0,0,0,8,65)!=MemoryStatus::invalid||
       m.reduce_arithmetic(NativeArithmetic::f64_divide,a.handle,0,b.handle,0,8,3)!=MemoryStatus::invalid||
       m.reduce_arithmetic(NativeArithmetic::f64_product,a.handle,0,b.handle,0,8,3)!=MemoryStatus::invalid||
       m.reduce_arithmetic(NativeArithmetic::f64_product,a.handle,0,a.handle,0,8,0)!=MemoryStatus::invalid||raw->arithmetic_calls!=4)return 248;
  }
  {
    unsigned local_frees=0;auto f=std::make_unique<Fake>(local_frees);auto* raw=f.get();raw->next=8;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),112,4);auto& m=*m_owner;
    auto a=m.allocate(48),b=m.allocate(48);
    if(a.status!=MemoryStatus::ok||b.status!=MemoryStatus::ok)return 240;
    auto check=[&]<class F>(NativeExtrema op){
      const F nan=std::numeric_limits<F>::quiet_NaN(),inf=std::numeric_limits<F>::infinity();
      const std::array<F,6> x{nan,F{7},-F{0},F{0},inf,nan},y{F{3},nan,F{0},-F{0},-inf,nan};
      std::array<F,6> z{};const bool minimum=(static_cast<unsigned>(op)&1)!=0;
      if(m.upload(a.handle,0,{reinterpret_cast<const std::uint8_t*>(x.data()),sizeof(x)})!=MemoryStatus::ok||
         m.upload(b.handle,0,{reinterpret_cast<const std::uint8_t*>(y.data()),sizeof(y)})!=MemoryStatus::ok||
         m.reduce_extrema(op,a.handle,0,b.handle,0,sizeof(x))!=MemoryStatus::ok||
         m.download(a.handle,0,{reinterpret_cast<std::uint8_t*>(z.data()),sizeof(z)})!=MemoryStatus::ok)return false;
      return z[0]==3&&z[1]==7&&z[2]==0&&z[3]==0&&std::signbit(z[2])==minimum&&std::signbit(z[3])==minimum&&z[4]==(minimum?-inf:inf)&&std::isnan(z[5]);
    };
    if(!check.template operator()<float>(NativeExtrema::f32_max)||!check.template operator()<float>(NativeExtrema::f32_min)||
       !check.template operator()<double>(NativeExtrema::f64_max)||!check.template operator()<double>(NativeExtrema::f64_min)||raw->extrema_calls!=4)return 241;
    if(m.reduce_extrema(static_cast<NativeExtrema>(4),a.handle,0,b.handle,0,8)!=MemoryStatus::invalid||
       m.reduce_extrema(NativeExtrema::f64_max,a.handle,4,b.handle,0,8)!=MemoryStatus::invalid||
       m.reduce_extrema(NativeExtrema::f32_min,a.handle,0,a.handle,4,8)!=MemoryStatus::invalid||
       m.reduce_extrema(NativeExtrema::f64_min,a.handle,40,b.handle,0,16)!=MemoryStatus::invalid||raw->extrema_calls!=4)return 242;
  }
  {
    unsigned local_frees=0;
    auto f=std::make_unique<Fake>(local_frees);auto* raw=f.get();raw->next=8;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),64,4);auto& m=*m_owner;
    auto a=m.allocate(24),b=m.allocate(24);
    if(a.status!=MemoryStatus::ok||b.status!=MemoryStatus::ok)return 204;
    const std::array<double,3> left{16777216.0,1.0,1e100},right{1.0,0x1p-40,-1e100};
    std::array<double,3> out{};
    const auto upload=[&](auto handle,const auto& values){return m.upload(handle,0,{reinterpret_cast<const std::uint8_t*>(values.data()),sizeof(values)});};
    if(upload(a.handle,left)!=MemoryStatus::ok||upload(b.handle,right)!=MemoryStatus::ok)return 205;
    if(m.reduce_add_f64(a.handle,0,b.handle,0,24)!=MemoryStatus::ok||raw->f64_calls!=1||raw->context_fences<2||
       m.download(a.handle,0,{reinterpret_cast<std::uint8_t*>(out.data()),sizeof(out)})!=MemoryStatus::ok||
       out[0]!=16777217.0||out[1]!=1.0+0x1p-40||out[2]!=0.0)return 206;
    if(m.reduce_add_f64(a.handle,1,b.handle,0,8)!=MemoryStatus::invalid||
       m.reduce_add_f64(a.handle,0,b.handle,4,8)!=MemoryStatus::invalid||
       m.reduce_add_f64(a.handle,0,b.handle,0,7)!=MemoryStatus::invalid||
       m.reduce_add_f64(a.handle,16,b.handle,0,16)!=MemoryStatus::invalid||
       m.reduce_add_f64(a.handle,0,a.handle,8,16)!=MemoryStatus::invalid||
       m.reduce_add_f64(a.handle,0,b.handle,0,reduction_max_bytes+8)!=MemoryStatus::invalid||
       raw->f64_calls!=1)return 207;
    raw->f64_prepare=MemoryStatus::unavailable;
    if(m.reduce_add_f64(a.handle,0,b.handle,0,8)!=MemoryStatus::unavailable||raw->f64_calls!=1)return 208;
    raw->f64_prepare=MemoryStatus::ok;raw->f64_fail=true;
    if(m.reduce_add_f64(a.handle,0,b.handle,0,8)!=MemoryStatus::driver_error||raw->f64_calls!=2)return 209;
  }
  {
    static_assert(narrow_dst_width(NarrowReduce::e4m3_init)==4&&narrow_src_width(NarrowReduce::e4m3_init)==1);
    static_assert(narrow_dst_width(NarrowReduce::e5m2_finish)==1&&narrow_src_width(NarrowReduce::e5m2_finish)==4);
    static_assert(narrow_extrema(NarrowReduce::f16_max)&&!narrow_finish(NarrowReduce::f16_max)&&narrow_src_width(NarrowReduce::f16_max)==2);
    static_assert(narrow_extrema(NarrowReduce::e5m2_min)&&narrow_fp8(NarrowReduce::e5m2_min)&&narrow_dst_width(NarrowReduce::e5m2_min)==4&&narrow_src_width(NarrowReduce::e5m2_min)==1);
    static_assert(!valid_narrow_reduce(static_cast<NarrowReduce>(24)));
    unsigned local_frees=0;
    auto f=std::make_unique<Fake>(local_frees);auto* raw=f.get();raw->next=4;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),64,4);auto& m=*m_owner;
    auto wide=m.allocate(16),small=m.allocate(8);
    if(wide.status!=MemoryStatus::ok||small.status!=MemoryStatus::ok)return 201;
    if(m.narrow_reduce(NarrowReduce::e4m3_init,wide.handle,0,small.handle,1,3)!=MemoryStatus::ok||
       m.narrow_reduce(NarrowReduce::e5m2_add,wide.handle,0,small.handle,1,3)!=MemoryStatus::ok||
       m.narrow_reduce(NarrowReduce::e5m2_finish,small.handle,1,wide.handle,0,3)!=MemoryStatus::ok||raw->narrow_calls!=3)return 202;
    if(m.narrow_reduce(NarrowReduce::e4m3_init,wide.handle,1,small.handle,0,1)!=MemoryStatus::invalid||
       m.narrow_reduce(NarrowReduce::e4m3_init,wide.handle,0,small.handle,7,2)!=MemoryStatus::invalid||
       m.narrow_reduce(NarrowReduce::e4m3_finish,wide.handle,1,wide.handle,0,2)!=MemoryStatus::invalid||
       m.narrow_reduce(static_cast<NarrowReduce>(24),wide.handle,0,small.handle,0,1)!=MemoryStatus::invalid||raw->narrow_calls!=3)return 203;
    for(auto op:{NarrowReduce::f16_max,NarrowReduce::f16_min,NarrowReduce::bf16_max,NarrowReduce::bf16_min,NarrowReduce::e4m3_max,NarrowReduce::e4m3_min,NarrowReduce::e5m2_max,NarrowReduce::e5m2_min}){
      if(m.narrow_reduce(op,wide.handle,0,small.handle,0,3)!=MemoryStatus::ok)return 243;
      if(m.narrow_reduce(op,wide.handle,1,small.handle,0,1)!=MemoryStatus::invalid)return 244;
    }
    if(raw->narrow_calls!=11)return 245;
    static_assert(narrow_product(NarrowReduce::f16_product)&&!narrow_finish(NarrowReduce::f16_product)&&narrow_src_width(NarrowReduce::f16_product)==2);
    static_assert(narrow_product(NarrowReduce::e5m2_product)&&!narrow_finish(NarrowReduce::e5m2_product)&&narrow_src_width(NarrowReduce::e5m2_product)==1);
    for(auto op:{NarrowReduce::f16_product,NarrowReduce::bf16_product,NarrowReduce::e4m3_product,NarrowReduce::e5m2_product}){
      if(m.narrow_reduce(op,wide.handle,0,small.handle,0,3)!=MemoryStatus::ok)return 249;
      if(m.narrow_reduce(op,wide.handle,1,small.handle,0,1)!=MemoryStatus::invalid)return 250;
    }
    if(raw->narrow_calls!=15)return 251;
  }
  {
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();auto m_owner=std::make_unique<MemorySession>(std::move(f),32,2);auto& m=*m_owner;
    raw->fail=true;if(m.allocate(8).status!=MemoryStatus::driver_error||m.used_bytes())return 1;
    raw->fail=false;auto a=m.allocate(16),b=m.allocate(16);
    if(a.status!=MemoryStatus::ok||b.status!=MemoryStatus::ok||m.allocate(1).status!=MemoryStatus::limit)return 2;
    std::array<std::uint8_t,4> in{1,2,3,4},out{};
    if(m.upload(a.handle,12,in)!=MemoryStatus::ok||m.copy(b.handle,0,a.handle,12,4)!=MemoryStatus::ok||m.download(b.handle,0,out)!=MemoryStatus::ok||in!=out)return 3;
    if(m.upload(a.handle,13,in)!=MemoryStatus::invalid||m.download(999,0,out)!=MemoryStatus::invalid||m.copy(a.handle,13,a.handle,12,3)!=MemoryStatus::invalid)return 4;
    if(m.free(a.handle)!=MemoryStatus::ok||m.free(a.handle)!=MemoryStatus::invalid||m.used_bytes()!=16)return 5;
  }
  if(frees!=2)return 6;
  {
    // Run before the process-wide native DMA quarantine test.
    auto f=std::make_unique<Fake>(frees),g=std::make_unique<Fake>(frees);
    auto* src=f.get();auto* dst=g.get();src->ordered_supported=dst->ordered_supported=true;src->scoped=dst->scoped=true;
    auto a_owner=std::make_unique<MemorySession>(std::move(f),64,8,false,true);
    auto b_owner=std::make_unique<MemorySession>(std::move(g),64,8,false,true);
    auto& a=*a_owner;auto& b=*b_owner;
    if(a.load_ptx("test").status!=MemoryStatus::ok||b.load_ptx("test").status!=MemoryStatus::ok)return 89;
    auto x=a.collective_acquire(8,true),y=b.collective_acquire(8,true),z=b.allocate(8);
    if(x.status!=MemoryStatus::ok||y.status!=MemoryStatus::ok||z.status!=MemoryStatus::ok||src->ordered_allocs!=1||dst->ordered_allocs!=1)return 90;
    std::array<std::uint8_t,4> in{1,2,3,4},out{};
    if(a.upload(x.handle,0,in)!=MemoryStatus::ok||a.prepare_peer_source(x.handle)!=MemoryStatus::ok)return 91;
    bool scoped=false;
    if(b.copy_peer_from(a,y.handle,0,x.handle,0,4,&scoped)!=MemoryStatus::unavailable||scoped||dst->native_copies||dst->pool_probes!=1||!dst->saw_ordered_dst||!dst->saw_ordered_src)return 92;
    dst->ordered_peer_allowed=true;
    if(b.copy_peer_from(a,y.handle,0,x.handle,0,4,&scoped)!=MemoryStatus::ok||!scoped||dst->native_copies!=1||dst->pool_probes!=2||b.download(y.handle,0,out)!=MemoryStatus::ok||out!=in)return 93;
    if(b.copy_peer_from(a,z.handle,0,x.handle,0,4)!=MemoryStatus::ok||dst->pool_probes!=3||dst->saw_ordered_dst||!dst->saw_ordered_src||dst->native_copies!=2)return 94;
    dst->scoped=false;
    if(b.copy_peer_from(a,y.handle,0,x.handle,0,4)!=MemoryStatus::unavailable||dst->pool_probes!=3||dst->native_copies!=2)return 95;
    if(a.collective_release(x.handle)!=MemoryStatus::ok||b.collective_release(y.handle)!=MemoryStatus::ok)return 96;
  }
  {
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->ipc_enabled=true;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),ipc_scratch_bytes+16,2);auto& m=*m_owner;
    auto a=m.allocate(16);if(a.status!=MemoryStatus::ok||!m.ipc_scratch_available())return 7;
    int fd=-1;std::uint64_t charge=0;raw->fence_fail=true;
    if(m.ipc_export(a.handle,0,8,fd,charge)!=MemoryStatus::driver_error||m.used_bytes()!=16||charge||raw->ipc_calls)return 8;
    if(m.ipc_import(a.handle,0,8,0)!=MemoryStatus::driver_error||m.used_bytes()!=16||raw->ipc_calls)return 9;
    raw->fence_fail=false;
    if(m.ipc_export(a.handle,0,8,fd,charge)!=MemoryStatus::unavailable||m.used_bytes()!=16||raw->ipc_calls!=1)return 10;
    if(m.ipc_import(a.handle,0,8,0)!=MemoryStatus::unavailable||m.used_bytes()!=16||raw->ipc_calls!=2)return 11;
  }
  {
    auto f=std::make_unique<Fake>(frees);f->ipc_enabled=true;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),ipc_scratch_bytes,2);auto& m=*m_owner;
    if(m.allocate(16).status!=MemoryStatus::ok||m.ipc_scratch_available())return 12;
  }
  if(ipc_scratch_usage().charged_bytes)return 13;
  {
    auto f=std::make_unique<Fake>(frees);f->ipc_enabled=true;f->export_result=MemoryStatus::ok;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),ipc_scratch_bytes+16,2);auto& m=*m_owner;
    auto a=m.allocate(16);int fd=-1;std::uint64_t charge=0;
    if(m.ipc_export(a.handle,0,8,fd,charge)!=MemoryStatus::ok||!charge||ipc_scratch_usage().charged_bytes!=ipc_scratch_bytes)return 14;
    m.release_ipc_charge(charge+1);
    if(ipc_scratch_usage().charged_bytes!=ipc_scratch_bytes||m.reset_context()!=MemoryStatus::not_ready)return 15;
    m.release_ipc_charge(charge);m.release_ipc_charge(charge);
    if(ipc_scratch_usage().charged_bytes||m.used_bytes()!=16)return 16;
    if(m.ipc_export(a.handle,0,8,fd,charge)!=MemoryStatus::ok)return 17;
    // No ACK: destructor must retain the global charge.
  }
  if(ipc_scratch_usage().quarantined_bytes!=ipc_scratch_bytes)return 18;
  {
    auto f=std::make_unique<Fake>(frees);f->ipc_enabled=true;f->import_result=MemoryStatus::driver_error;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),ipc_scratch_bytes+16,2);auto& m=*m_owner;
    auto a=m.allocate(16);
    if(m.reserve_ipc_import()!=MemoryStatus::ok||m.reserve_ipc_import()!=MemoryStatus::not_ready)return 19;
    m.cancel_ipc_import();
    if(ipc_scratch_usage().charged_bytes!=ipc_scratch_bytes||m.used_bytes()!=16)return 20;
    if(m.ipc_import(a.handle,0,8,0)!=MemoryStatus::driver_error||ipc_scratch_usage().quarantined_bytes!=2*ipc_scratch_bytes)return 21;
  }
  {
    // Other sessions cannot reuse the quarantined capacity.
    std::vector<std::unique_ptr<MemorySession>> held;
    for(std::size_t i=2;i<ipc_process_limit_bytes/ipc_scratch_bytes;++i){
      auto f=std::make_unique<Fake>(frees);f->ipc_enabled=true;
      auto m=std::make_unique<MemorySession>(std::move(f),ipc_scratch_bytes,1);
      if(m->reserve_ipc_import()!=MemoryStatus::ok)return 22;
      held.push_back(std::move(m));
    }
    auto f=std::make_unique<Fake>(frees);f->ipc_enabled=true;
    auto extra_owner=std::make_unique<MemorySession>(std::move(f),ipc_scratch_bytes,1);auto& extra=*extra_owner;
    if(extra.ipc_scratch_available()||extra.reserve_ipc_import()!=MemoryStatus::limit||extra.used_bytes())return 23;
    held.clear();
    if(extra.reserve_ipc_import()!=MemoryStatus::ok)return 24;
  }
  {
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->gdr_enabled=true;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),gdr_scratch_bytes+16,2);auto& m=*m_owner;
    auto a=m.allocate(16);GdrRegion r{};
    std::array<std::uint8_t,4> in{5,6,7,8},out{};
    if(m.upload(a.handle,0,in)!=MemoryStatus::ok||m.gdr_prepare(a.handle,0,4,false,r)!=MemoryStatus::ok||m.used_bytes()!=gdr_scratch_bytes+16)return 26;
    if(m.reset_context()!=MemoryStatus::not_ready||m.gdr_commit(a.handle,4,4,r)!=MemoryStatus::ok||raw->gdr_flushes!=1)return 27;
    if(m.gdr_refill(a.handle,4,4,false,r)!=MemoryStatus::ok||raw->gdr_allocations!=1||m.gdr_commit(a.handle,8,4,r)!=MemoryStatus::ok||raw->gdr_flushes!=2)return 32;
    auto wrong=r;wrong.fd=1;if(m.gdr_refill(a.handle,0,4,false,wrong)!=MemoryStatus::invalid)return 33;
    if(m.gdr_recycle(r)!=MemoryStatus::ok||r.address||r.fd>=0||m.used_bytes()!=gdr_scratch_bytes+16||raw->gdr_releases)return 28;
    r.token[0]=9;
    if(m.gdr_prepare(a.handle,4,4,false,r)!=MemoryStatus::ok||raw->gdr_allocations!=1||r.token[0]!=9)return 29;
    if(m.gdr_recycle(r)!=MemoryStatus::ok||m.download(a.handle,4,out)!=MemoryStatus::ok||out!=in)return 30;
    // Quota/object pressure can reclaim idle scratch rather than refusing a user allocation.
    auto b=m.allocate(8);if(b.status!=MemoryStatus::ok||raw->gdr_releases!=1||m.used_bytes()!=24)return 31;
  }
  {
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->gdr_enabled=true;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),gdr_scratch_bytes+16,2);auto& m=*m_owner;
    auto a=m.allocate(16);GdrRegion r{};
    std::array<std::uint8_t,32> key{};std::array<std::uint8_t,40> aad{};
    std::array<std::uint8_t,4> in{1,2,3,4},out{},zero{};
    if(m.upload(a.handle,0,in)!=MemoryStatus::ok||m.gdr_prepare(a.handle,0,4,false,r,true)!=MemoryStatus::ok||
       m.gdr_seal(4,r,key,aad)!=MemoryStatus::ok||m.gdr_seal(4,r,key,aad)!=MemoryStatus::invalid)return 34;
    if(m.gdr_refill(a.handle,4,4,true,r,true)!=MemoryStatus::ok)return 35;
    if(m.gdr_commit(a.handle,4,4,r)!=MemoryStatus::invalid||raw->gdr_flushes)return 36;
    raw->aead_valid=false;
    if(m.gdr_commit(a.handle,4,4,r,key,aad)!=MemoryStatus::invalid||raw->gdr_flushes!=1||
       m.download(a.handle,4,out)!=MemoryStatus::ok||out!=zero)return 37;
    raw->aead_valid=true;
    if(m.gdr_commit(a.handle,4,4,r,key,aad)!=MemoryStatus::invalid||
       m.gdr_refill(a.handle,4,4,true,r,true)!=MemoryStatus::ok||
       m.gdr_commit(a.handle,4,4,r,key,aad)!=MemoryStatus::ok||raw->aead_calls!=3||
       m.gdr_commit(a.handle,4,4,r,key,aad)!=MemoryStatus::invalid||
       m.download(a.handle,4,out)!=MemoryStatus::ok||out!=in||m.gdr_release(r)!=MemoryStatus::ok)return 38;
  }
  {
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->gdr_enabled=true;raw->scoped=true;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),gdr_scratch_bytes+64,8,false,true);auto& m=*m_owner;
    auto a=m.allocate(16),b=m.allocate(16),c=m.allocate(16),stream=m.create_sync(SyncKind::stream);
    std::array<std::uint8_t,4> in{7,8,9,10};
    if(m.upload(a.handle,0,in)!=MemoryStatus::ok)return 39;
    std::uint64_t receipt=0;
    if(m.copy_async(b.handle,0,c.handle,0,4,stream.handle,&receipt)!=MemoryStatus::ok||!receipt)return 40;
    auto baseline=raw->context_fences;GdrRegion region{};
    if(m.gdr_prepare(a.handle,0,4,false,region)!=MemoryStatus::ok||
       m.gdr_commit(a.handle,4,4,region)!=MemoryStatus::ok||raw->scoped_copies!=2||
       raw->context_fences!=baseline||m.query_transfer(receipt)!=MemoryStatus::not_ready||
       m.free(b.handle)!=MemoryStatus::not_ready)return 41;
    // A busy target cannot skip its dependency fence.
    if(m.gdr_refill(b.handle,0,4,false,region)!=MemoryStatus::ok||
       raw->context_fences!=baseline+1||m.query_transfer(receipt)!=MemoryStatus::ok||
       m.gdr_release(region)!=MemoryStatus::ok)return 42;
  }
  {
    auto a=std::make_unique<Fake>(frees),b=std::make_unique<Fake>(frees);
    auto* src=a.get();auto* dst=b.get();src->scoped=dst->scoped=true;
    auto s=std::make_unique<MemorySession>(std::move(a),64,8,false,true);
    auto d=std::make_unique<MemorySession>(std::move(b),64,8,false,true);
    auto sh=s->allocate(8),dh=d->allocate(8),x=s->allocate(8),y=s->allocate(8),st=s->create_sync(SyncKind::stream);
    std::array<std::uint8_t,4> data{1,2,3,4};
    if(s->upload(sh.handle,0,data)!=MemoryStatus::ok)return 43;
    std::uint64_t receipt=0;
    if(s->copy_async(x.handle,0,y.handle,0,4,st.handle,&receipt)!=MemoryStatus::ok||!receipt)return 44;
    auto baseline=src->context_fences;bool scoped=false;
    if(s->prepare_peer_source(sh.handle)!=MemoryStatus::ok||
       d->copy_peer_from(*s,dh.handle,0,sh.handle,0,4,&scoped)!=MemoryStatus::ok||!scoped||
       src->context_fences!=baseline||dst->context_fences||s->query_transfer(receipt)!=MemoryStatus::not_ready||
       dst->native_copies!=1||!std::equal(data.begin(),data.end(),dst->data.begin()+1))return 45;
    dst->peer_fail=true;
    if(d->copy_peer_from(*s,dh.handle,0,sh.handle,0,4,&scoped)!=MemoryStatus::driver_error||scoped||
       !s->peer_quarantined()||!d->peer_quarantined()||
       s->free(sh.handle)!=MemoryStatus::driver_error||d->reset_context()!=MemoryStatus::driver_error)return 46;
    auto before=frees;s.reset();d.reset();if(frees!=before)return 47;
    // Process admission latch stays closed after the failed pair.
    auto a2=std::make_unique<Fake>(frees),b2=std::make_unique<Fake>(frees);auto* raw=b2.get();a2->scoped=b2->scoped=true;
    auto s2=std::make_unique<MemorySession>(std::move(a2),16,2,false,true);
    auto d2=std::make_unique<MemorySession>(std::move(b2),16,2,false,true);
    auto h1=s2->allocate(8),h2=d2->allocate(8);
    if(d2->copy_peer_from(*s2,h2.handle,0,h1.handle,0,4)!=MemoryStatus::unavailable||raw->native_copies)return 48;
  }
  {
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;
    auto m=std::make_unique<MemorySession>(std::move(f),64,8,false,true);
    auto a=m->allocate(8),b=m->allocate(8),c=m->allocate(8),st=m->create_sync(SyncKind::stream);
    std::array<std::uint8_t,4> in{1,2,3,4},out{};
    std::uint64_t receipt=0;
    if(m->copy_async(b.handle,0,c.handle,0,4,st.handle,&receipt)!=MemoryStatus::ok||!receipt)return 49;
    auto baseline=raw->context_fences;
    if(m->peer_upload(a.handle,0,in)!=MemoryStatus::ok||m->peer_download(a.handle,0,out)!=MemoryStatus::ok||out!=in||
       raw->context_fences!=baseline||raw->host_up!=1||raw->host_down!=1||
       raw->legacy_up||raw->legacy_down||m->query_transfer(receipt)!=MemoryStatus::not_ready)return 50;
    if(m->peer_upload(b.handle,0,in)!=MemoryStatus::ok||raw->context_fences!=baseline+1||
       m->query_transfer(receipt)!=MemoryStatus::ok)return 51;
    raw->scoped=false;
    if(m->peer_download(a.handle,0,out)!=MemoryStatus::ok||out!=in||raw->legacy_down!=1)return 52;
    raw->scoped=true;raw->host_fail=true;
    if(m->peer_upload(a.handle,0,in)!=MemoryStatus::driver_error||raw->legacy_up||
       m->peer_download(a.handle,0,out)!=MemoryStatus::driver_error||raw->legacy_down!=1)return 53;
  }
  {
    // Four authenticated fragments, with a late failure after private
    // GPU writes. No output publication or leaked ledger charge.
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;
    auto m=std::make_unique<MemorySession>(std::move(f),64,4,false,true);
    auto a=m->allocate(16);
    std::array<std::uint8_t,16> original{},out{},expected{};
    original.fill(9);for(unsigned i=0;i<expected.size();++i)expected[i]=static_cast<std::uint8_t>(i+1);
    if(m->upload(a.handle,0,original)!=MemoryStatus::ok)return 54;
    unsigned fragment=0;
    auto result=m->peer_receive_transaction(a.handle,0,16,4,[&](std::span<std::uint8_t> b){
      if(fragment==3)return false;
      std::copy_n(expected.begin()+4*fragment++,b.size(),b.begin());return true;
    });
    if(result!=MemoryStatus::driver_error||fragment!=3||raw->host_up!=3||m->used_bytes()!=16||
       m->download(a.handle,0,out)!=MemoryStatus::ok||out!=original)return 55;
    fragment=0;
    result=m->peer_receive_transaction(a.handle,0,16,4,[&](std::span<std::uint8_t> b){
      std::copy_n(expected.begin()+4*fragment++,b.size(),b.begin());return true;
    });
    if(result!=MemoryStatus::ok||fragment!=4||raw->host_up!=7||m->used_bytes()!=32||
       m->download(a.handle,0,out)!=MemoryStatus::ok||out!=expected)return 56;
    // Guessing the private ledger handle cannot expose scratch. The
    // second successful record reuses capacity without a backend free.
    if(m->valid_transfer_range(a.handle+2,0,1)||m->free(a.handle+2)!=MemoryStatus::invalid)return 59;
    auto before=frees;fragment=0;
    if(m->peer_receive_transaction(a.handle,0,16,4,[&](std::span<std::uint8_t> b){
      std::copy_n(expected.begin()+4*fragment++,b.size(),b.begin());return true;
    })!=MemoryStatus::ok||fragment!=4||frees!=before||m->used_bytes()!=32)return 60;
    auto quota=m->allocate(48);
    if(quota.status!=MemoryStatus::ok||frees!=before+1||m->used_bytes()!=64)return 57;
    fragment=0;
    if(m->peer_receive_transaction(a.handle,0,16,4,[&](auto){++fragment;return true;})!=MemoryStatus::unavailable||fragment)return 58;
  }
  {
    // Collective-only operations must not retire unrelated transfers.
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;raw->next=4;
    auto m=std::make_unique<MemorySession>(std::move(f),64,8,false,true);
    auto a=m->allocate(8),b=m->allocate(8),c=m->allocate(8),d=m->allocate(8),st=m->create_sync(SyncKind::stream);
    std::array<std::uint8_t,4> one{0,0,128,63},two{0,0,0,64},out{};
    if(m->upload(a.handle,0,one)!=MemoryStatus::ok||m->upload(b.handle,0,two)!=MemoryStatus::ok)return 61;
    std::uint64_t receipt=0;
    if(m->copy_async(c.handle,0,d.handle,0,4,st.handle,&receipt)!=MemoryStatus::ok||!receipt)return 62;
    auto baseline=raw->context_fences;
    if(m->collective_copy(a.handle,4,a.handle,0,4)!=MemoryStatus::ok||
       m->collective_add_f32(a.handle,0,b.handle,0,4)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->scoped_adds!=1||raw->legacy_adds||
       raw->context_fences!=baseline||m->query_transfer(receipt)!=MemoryStatus::not_ready||
       m->free(c.handle)!=MemoryStatus::not_ready)return 63;
    if(m->peer_download(a.handle,0,out)!=MemoryStatus::ok||out!=std::array<std::uint8_t,4>{0,0,64,64})return 64;
    // A busy destination must use the legacy fence, not private stream.
    if(m->collective_copy(c.handle,0,a.handle,0,4)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->context_fences!=baseline+2||
       m->query_transfer(receipt)!=MemoryStatus::ok)return 65;
    raw->scoped=false;
    if(m->collective_add_f32(a.handle,0,b.handle,0,4)!=MemoryStatus::ok||raw->legacy_adds!=1)return 66;
    raw->scoped=true;raw->scoped_fail=true;baseline=raw->context_fences;
    if(m->collective_copy(a.handle,0,b.handle,0,4)!=MemoryStatus::driver_error||
       raw->scoped_copies!=2||raw->context_fences!=baseline)return 67;
    raw->fence_fail=true;
    if(m->free(a.handle)!=MemoryStatus::driver_error||raw->context_fences!=baseline+1)return 68;
    raw->fence_fail=false;
  }
  {
    // Relay uses a private positively fenced staging stream, leaving
    // unrelated leases intact. A busy allocation takes the legacy route.
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;
    auto m=std::make_unique<MemorySession>(std::move(f),64,8,false,true);
    auto a=m->allocate(8),b=m->allocate(8),c=m->allocate(8),st=m->create_sync(SyncKind::stream);
    std::array<std::uint8_t,4> data{11,22,33,44},out{};
    std::uint64_t receipt=0;
    if(m->copy_async(b.handle,0,c.handle,0,4,st.handle,&receipt)!=MemoryStatus::ok||!receipt)return 69;
    auto baseline=raw->context_fences;
    if(m->collective_upload(a.handle,0,data)!=MemoryStatus::ok||
       m->collective_download(a.handle,0,out)!=MemoryStatus::ok||out!=data||
       raw->host_up!=1||raw->host_down!=1||raw->legacy_up||raw->legacy_down||
       raw->context_fences!=baseline||m->query_transfer(receipt)!=MemoryStatus::not_ready)return 70;
    if(m->collective_upload(b.handle,0,data)!=MemoryStatus::ok||
       raw->legacy_up!=1||raw->host_up!=1||raw->context_fences!=baseline+2||
       m->query_transfer(receipt)!=MemoryStatus::ok)return 71;
    raw->scoped=false;
    if(m->collective_download(b.handle,0,out)!=MemoryStatus::ok||out!=data||raw->legacy_down!=1)return 72;
    raw->scoped=true;raw->host_fail=true;baseline=raw->context_fences;
    if(m->collective_upload(a.handle,0,data)!=MemoryStatus::driver_error||
       raw->legacy_up!=1||raw->context_fences!=baseline)return 73;
    // Uncertain state must fence before another allocation-scoped call.
    raw->fence_fail=true;
    if(m->collective_download(a.handle,0,out)!=MemoryStatus::driver_error||
       raw->legacy_down!=1||raw->host_down!=1)return 74;
    raw->fence_fail=false;
  }
  {
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();
    auto m_owner=std::make_unique<MemorySession>(std::move(f),32,8,false,true);auto& m=*m_owner;
    const auto before=frees;
    auto a=m.collective_acquire(8);auto b=m.collective_acquire(8);
    if(a.status!=MemoryStatus::ok||b.status!=MemoryStatus::ok)return 75;
    auto cursor=raw->next;
    if(m.collective_release(a.handle)!=MemoryStatus::ok||m.collective_release(b.handle)!=MemoryStatus::ok||
       m.used_bytes()!=16||frees!=before||m.valid_transfer_range(a.handle,0,1)||
       m.free(a.handle)!=MemoryStatus::invalid)return 76;
    auto c=m.collective_acquire(8),d=m.collective_acquire(8);
    if(c.status!=MemoryStatus::ok||d.status!=MemoryStatus::ok||c.handle==a.handle||d.handle==b.handle||
       c.handle==d.handle||raw->next!=cursor||m.used_bytes()!=16)return 77;
    auto st=m.create_sync(SyncKind::stream);std::uint64_t receipt=0;
    if(st.status!=MemoryStatus::ok||m.copy_async(c.handle,0,d.handle,0,4,st.handle,&receipt)!=MemoryStatus::ok||
       m.collective_release(c.handle)!=MemoryStatus::not_ready)return 78;
    if(m.synchronize(SyncKind::stream,st.handle)!=MemoryStatus::ok||
       m.collective_release(c.handle)!=MemoryStatus::ok||m.collective_release(d.handle)!=MemoryStatus::ok)return 79;
    auto user=m.allocate(32);
    if(user.status!=MemoryStatus::ok||m.used_bytes()!=32||frees!=before+2||
       m.collective_release(user.handle)!=MemoryStatus::invalid)return 80;
    if(m.free(user.handle)!=MemoryStatus::ok)return 81;
  }
  {
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->ordered_supported=true;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),64,8,false,true);auto& m=*m_owner;
    auto mod=m.load_ptx("test");if(mod.status!=MemoryStatus::ok)return 82;
    auto a=m.collective_acquire(8,true),b=m.collective_acquire(8,false);
    if(a.status!=MemoryStatus::ok||b.status!=MemoryStatus::ok||raw->ordered_allocs!=1)return 83;
    auto before=raw->context_fences;
    if(m.collective_release(a.handle)!=MemoryStatus::ok||raw->ordered_frees!=1||raw->context_fences!=before||
       m.collective_release(b.handle)!=MemoryStatus::ok||raw->ordered_frees!=1)return 84;
    raw->ordered_alloc_status=MemoryStatus::limit;
    auto refused=m.collective_acquire(8,true);
    if(refused.status!=MemoryStatus::limit||refused.handle||m.used_bytes()!=4)return 85;
    raw->ordered_alloc_status=MemoryStatus::unavailable;
    auto fallback=m.collective_acquire(8,true);
    if(fallback.status!=MemoryStatus::ok||m.collective_release(fallback.handle)!=MemoryStatus::ok||raw->ordered_frees!=1)return 86;
    raw->ordered_alloc_status=MemoryStatus::ok;
    auto c=m.collective_acquire(8,true);if(c.status!=MemoryStatus::ok)return 87;
    raw->ordered_free_fail=true;
    if(m.collective_release(c.handle)!=MemoryStatus::driver_error||m.valid_transfer_range(c.handle,0,1)||
       m.free(c.handle)!=MemoryStatus::driver_error||raw->ordered_frees!=2||m.used_bytes()!=12)return 88;
  }
  {
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),64,16,true,true);auto& m=*m_owner;
    auto mod=m.load_ptx("test"),fn=m.get_function(mod.handle,"kernel");
    auto a=m.allocate(8),b=m.allocate(8),c=m.allocate(8),d=m.allocate(8);
    auto st=m.create_sync(SyncKind::stream),other=m.create_sync(SyncKind::stream),event=m.create_sync(SyncKind::event);
    const LaunchShape shape{{1,1,1},{1,1,1},0};
    auto launch=[&](std::uint64_t stream){return m.launch(fn.handle,stream,shape,{});};
    if(fn.status!=MemoryStatus::ok||event.status!=MemoryStatus::ok)return 97;
    // Loaded but idle module: independent fixed copies stay scoped.
    auto base=raw->context_fences;
    if(m.collective_copy(a.handle,0,b.handle,0,4)!=MemoryStatus::ok||raw->scoped_copies!=1||raw->context_fences!=base)return 98;
    if(launch(st.handle)!=MemoryStatus::ok||m.record(event.handle,st.handle)!=MemoryStatus::ok||
       launch(st.handle)!=MemoryStatus::ok||m.synchronize(SyncKind::event,event.handle)!=MemoryStatus::ok||
       m.synchronize(SyncKind::stream,other.handle)!=MemoryStatus::ok)return 99;
    // Old event and unrelated stream do not cover the later launch.
    if(m.collective_copy(a.handle,0,b.handle,0,4)!=MemoryStatus::ok||raw->scoped_copies!=1||raw->context_fences!=base+2)return 100;
    if(launch(st.handle)!=MemoryStatus::ok||m.record(event.handle,st.handle)!=MemoryStatus::ok||
       m.wait_event(other.handle,event.handle)!=MemoryStatus::ok||m.synchronize(SyncKind::stream,other.handle)!=MemoryStatus::ok)return 101;
    base=raw->context_fences;
    std::uint64_t receipt=0;
    if(m.copy_async(c.handle,0,d.handle,0,4,st.handle,&receipt)!=MemoryStatus::ok||
       m.collective_copy(a.handle,0,b.handle,0,4)!=MemoryStatus::ok||raw->scoped_copies!=2||
       raw->context_fences!=base||m.query_transfer(receipt)!=MemoryStatus::not_ready)return 102;
    // A legacy-stream command includes the previously issued blocking work.
    if(launch(st.handle)!=MemoryStatus::ok||launch(0)!=MemoryStatus::ok||m.synchronize(SyncKind::stream,0)!=MemoryStatus::ok||
       m.collective_copy(a.handle,0,b.handle,0,4)!=MemoryStatus::ok||raw->scoped_copies!=3||raw->context_fences!=base)return 103;
    for(std::size_t i=0;i<TransferCompletion::capacity+1;++i)if(launch(st.handle)!=MemoryStatus::ok)return 104;
    if(raw->context_fences!=base+1||m.destroy_sync(SyncKind::stream,st.handle)!=MemoryStatus::ok||
       m.collective_copy(a.handle,0,b.handle,0,4)!=MemoryStatus::ok||raw->scoped_copies!=4||raw->context_fences!=base+1)return 105;
    raw->launch_fail=true;
    if(launch(other.handle)!=MemoryStatus::driver_error)return 106;
    raw->fence_fail=true;
    if(m.free(a.handle)!=MemoryStatus::driver_error||m.collective_copy(a.handle,0,b.handle,0,4)!=MemoryStatus::driver_error||raw->scoped_copies!=4)return 107;
    raw->fence_fail=false;
  }
  {
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;raw->unique_sync=true;raw->query_enabled=true;
    raw->query_results.fill(MemoryStatus::not_ready);
    auto m_owner=std::make_unique<MemorySession>(std::move(f),64,16,true,true);auto& m=*m_owner;
    auto mod=m.load_ptx("test"),fn=m.get_function(mod.handle,"kernel");
    auto a=m.allocate(8),b=m.allocate(8),c=m.allocate(8),d=m.allocate(8);
    auto st=m.create_sync(SyncKind::stream),other=m.create_sync(SyncKind::stream);
    const LaunchShape shape{{1,1,1},{1,1,1},0};
    auto launch=[&](std::uint64_t stream){return m.launch(fn.handle,stream,shape,{});};
    if(launch(st.handle)!=MemoryStatus::ok||launch(other.handle)!=MemoryStatus::ok)return 108;
    raw->query_results[1]=MemoryStatus::ok;
    auto base=raw->context_fences;
    // One incomplete opaque kernel still requires the full fence.
    if(m.collective_copy(a.handle,0,b.handle,0,4)!=MemoryStatus::ok||raw->stream_queries!=2||raw->scoped_copies||raw->context_fences!=base+2)return 109;
    if(launch(st.handle)!=MemoryStatus::ok)return 110;
    base=raw->context_fences;auto queries=raw->stream_queries;
    std::uint64_t receipt=0;
    if(m.copy_async(c.handle,0,d.handle,0,4,other.handle,&receipt)!=MemoryStatus::ok||
       m.collective_copy(a.handle,0,b.handle,0,4)!=MemoryStatus::ok||
       raw->stream_queries!=queries+1||raw->scoped_copies!=1||raw->context_fences!=base||
       m.query_transfer(receipt)!=MemoryStatus::not_ready)return 111;
    // A positive query at free time does not fence unrelated streams.
    if(launch(st.handle)!=MemoryStatus::ok||m.free(a.handle)!=MemoryStatus::ok||
       raw->context_fences!=base||m.query_transfer(receipt)!=MemoryStatus::not_ready)return 112;
    auto e=m.allocate(8);
    if(e.status!=MemoryStatus::ok)return 113;
    for(std::size_t i=0;i<TransferCompletion::capacity+1;++i)if(launch(st.handle)!=MemoryStatus::ok)return 114;
    if(raw->context_fences!=base)return 115;
    // Fatal query is not evidence of completion and must never fall back.
    raw->query_results[1]=MemoryStatus::driver_error;
    if(m.collective_copy(e.handle,0,b.handle,0,4)!=MemoryStatus::driver_error||
       raw->scoped_copies!=1||raw->context_fences!=base)return 116;
    raw->fence_fail=true;
    if(m.free(e.handle)!=MemoryStatus::driver_error)return 117;
    raw->fence_fail=false;
  }
  {
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;raw->next=4;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),4096,24,true,true);auto& m=*m_owner;
    auto mod=m.load_ptx(bounded_add_f32_ptx),fn=m.get_function(mod.handle,"rf_add_f32");
    auto a=m.allocate(8),b=m.allocate(8),c=m.allocate(8),d=m.allocate(8),st=m.create_sync(SyncKind::stream);
    const LaunchShape shape{{1,1,1},{2,1,1},0};
    const std::array<KernelArg,3> args{{{ArgKind::buffer,a.handle,0},{ArgKind::buffer,b.handle,0},{ArgKind::u32,2,0}}};
    auto base=raw->context_fences;
    if(fn.status!=MemoryStatus::ok||m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
       m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||raw->scoped_copies!=1||raw->context_fences!=base)return 118;
    // The proven kernel still owns its two allocations. A conflicting
    // collective must use the original fence; unrelated work did not.
    if(m.collective_copy(a.handle,0,c.handle,0,8)!=MemoryStatus::ok||raw->scoped_copies!=1||raw->context_fences!=base+2)return 119;
    if(m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||m.synchronize(SyncKind::stream,st.handle)!=MemoryStatus::ok||
       m.collective_copy(a.handle,0,c.handle,0,8)!=MemoryStatus::ok||raw->scoped_copies!=2||raw->context_fences!=base+2)return 120;
    auto bad=args;bad[2].value=3; // full interval cannot be proven
    if(m.launch(fn.handle,st.handle,shape,bad)!=MemoryStatus::ok||
       m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||raw->scoped_copies!=2||raw->context_fences!=base+4)return 121;
    auto multidim=shape;multidim.grid[1]=2;
    if(m.launch(fn.handle,st.handle,multidim,args)!=MemoryStatus::ok||
       m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||raw->scoped_copies!=2||raw->context_fences!=base+6)return 122;
    // A same-named entry with any changed executable token is opaque.
    std::string altered=bounded_add_f32_ptx;
    altered.replace(altered.find("add.rn.f32"),10,"sub.rn.f32");
    auto other=m.load_ptx(altered),other_fn=m.get_function(other.handle,"rf_add_f32");
    if(other_fn.status!=MemoryStatus::ok||m.launch(other_fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
       m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||raw->scoped_copies!=2||raw->context_fences!=base+8)return 123;
    if(m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||m.free(a.handle)!=MemoryStatus::ok||
       raw->context_fences!=base+9)return 124;
  }
  {
    using Profile=BoundedKernelProfile;
    if(bounded_kernel_profile(bounded_add_f32_ptx)!=Profile::add_f32||
       bounded_kernel_profile(bounded_mul_f32_ptx)!=Profile::mul_f32||
       bounded_kernel_profile(bounded_copy_f32_ptx)!=Profile::copy_f32)return 125;
    std::string spaced=" \t\r\n";for(char ch:std::string_view(bounded_mul_f32_ptx)){
      if(ch=='\n')spaced+="\r\n\t";else spaced+=ch;
    }
    if(bounded_kernel_profile(spaced)!=Profile::mul_f32)return 126;
    auto commented=std::string("// compiler header\r\n")+bounded_mul_f32_ptx+"// trailing";
    commented.insert(commented.find("mul.rn.f32"),"/* atom.global.add.f32; } */ ");
    auto broken=std::string(bounded_mul_f32_ptx);broken.insert(broken.find("mul.rn.f32")+3,"/**/");
    auto nul=std::string(bounded_mul_f32_ptx)+"//";nul.push_back('\0');
    if(bounded_kernel_profile(commented)!=Profile::mul_f32||
       bounded_kernel_profile(broken)!=Profile::opaque||
       bounded_kernel_profile(std::string(bounded_mul_f32_ptx)+"/*")!=Profile::opaque||
       bounded_kernel_profile(std::string(bounded_mul_f32_ptx)+"/* /* */")!=Profile::opaque||
       bounded_kernel_profile(std::string(bounded_mul_f32_ptx)+"//\r.global .u32 extra;")!=Profile::opaque||
       bounded_kernel_profile(nul)!=Profile::opaque)return 176;
    std::string split=bounded_mul_f32_ptx;split.insert(split.find("mul.rn.f32")+3," ");
    if(bounded_kernel_profile(split)!=Profile::opaque||
       bounded_kernel_profile(std::string(bounded_copy_f32_ptx)+"\n.global .u32 extra;")!=Profile::opaque||
       bounded_kernel_profile(std::string(8193,' ')+bounded_add_f32_ptx)!=Profile::opaque)return 127;
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;raw->next=4;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),8192,24,true,true);auto& m=*m_owner;
    auto a=m.allocate(8),b=m.allocate(8),c=m.allocate(8),d=m.allocate(8),st=m.create_sync(SyncKind::stream);
    const LaunchShape shape{{1,1,1},{2,1,1},0};
    const std::array<KernelArg,3> args{{{ArgKind::buffer,a.handle,0},{ArgKind::buffer,b.handle,0},{ArgKind::u32,2,0}}};
    auto base=raw->context_fences;
    for(auto profile:{Profile::mul_f32,Profile::copy_f32}){
      auto text=profile==Profile::mul_f32?std::string_view(spaced):std::string_view(bounded_copy_f32_ptx);
      auto mod=m.load_ptx(text),fn=m.get_function(mod.handle,bounded_kernel_entry(profile));
      auto copies=raw->scoped_copies;
      if(fn.status!=MemoryStatus::ok||m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
         m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||
         raw->scoped_copies!=copies+1||raw->context_fences!=base||
         m.synchronize(SyncKind::stream,st.handle)!=MemoryStatus::ok)return 128;
    }
  }
  {
    using Profile=BoundedKernelProfile;
    std::string renamed=bounded_add_f32_ptx;
    auto replace_all=[&](std::string_view from,std::string_view to){
      std::size_t pos=0;
      while((pos=renamed.find(from,pos))!=std::string::npos){renamed.replace(pos,from.size(),to);pos+=to.size();}
    };
    replace_all("dst","rf_destination");replace_all("src","rf_source");
    replace_all("count","rf_elements");replace_all("DONE","rf_exit");
    replace_all("%rd","%rf_address");replace_all("%r","%rf_index");
    // The second replacement also changed the address prefix; it is
    // still an independent legal family, not an alias.
    replace_all("%p","%rf_guard");replace_all("%f","%rf_value");
    if(bounded_kernel_profile(renamed)!=Profile::add_f32)return 129;
    auto bad=renamed;
    auto at=bad.find("[rf_source]");if(at==std::string::npos)return 130;
    bad.replace(at,11,"[rf_destination]");
    if(bounded_kernel_profile(bad)!=Profile::opaque)return 131;
    bad=renamed;at=bad.find("%ctaid.x");bad.replace(at,8,"%ctaid.y");
    if(bounded_kernel_profile(bad)!=Profile::opaque)return 132;
    bad=renamed;at=bad.find("setp.ge.u32");bad.replace(at,11,"setp.gt.u32");
    if(bounded_kernel_profile(bad)!=Profile::opaque)return 133;
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;raw->next=4;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),8192,24,true,true);auto& m=*m_owner;
    auto mod=m.load_ptx(renamed),fn=m.get_function(mod.handle,"rf_add_f32");
    auto a=m.allocate(8),b=m.allocate(8),c=m.allocate(8),d=m.allocate(8),st=m.create_sync(SyncKind::stream);
    const LaunchShape shape{{1,1,1},{2,1,1},0};
    const std::array<KernelArg,3> args{{{ArgKind::buffer,a.handle,0},{ArgKind::buffer,b.handle,0},{ArgKind::u32,2,0}}};
    auto base=raw->context_fences;
    if(fn.status!=MemoryStatus::ok||m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
       m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->context_fences!=base)return 134;
  }
  {
    // Not a template: explicit register declarations, changed order,
    // separate multiply/add for the index, and a different entry.
    const std::string text=R"ptx(
.version 6.0
.target sm_50
.address_size 64
.visible .entry elementwise_test(.param .u64 output,.param .u64 input,.param .u32 length){
.reg .b32 %r1,%r2,%r3,%r4,%r5,%r6;
.reg .b64 %rd1,%rd2,%rd3,%rd4,%rd5;
.reg .pred %p1;
.reg .f32 %f1,%f2;
mov.u32 %r1,%ctaid.x;
mov.u32 %r2,%ntid.x;
mul.lo.u32 %r3,%r1,%r2;
mov.u32 %r4,%tid.x;
add.u32 %r5,%r4,%r3;
ld.param.u32 %r6,[length];
setp.ge.u32 %p1,%r5,%r6;
@%p1 bra exit;
ld.param.u64 %rd2,[input];
ld.param.u64 %rd1,[output];
mul.wide.u32 %rd3,%r5,4;
add.u64 %rd5,%rd3,%rd2;
add.u64 %rd4,%rd1,%rd3;
ld.global.f32 %f1,[%rd5];
ld.global.f32 %f2,[%rd4];
mul.rn.f32 %f1,%f1,%f2;
st.global.f32 [%rd4],%f1;
exit:
ret;
}
)ptx";
    if(prove_bounded_elementwise_ptx(text)!=std::optional<std::string_view>{"elementwise_test"}||
       bounded_kernel_profile(text)!=BoundedKernelProfile::opaque)return 135;
    auto changed=[&](std::string_view from,std::string_view to){
      auto bad=text;auto at=bad.find(from);
      if(at==std::string::npos)return false;
      bad.replace(at,from.size(),to);return !prove_bounded_elementwise_ptx(bad);
    };
    if(!changed("setp.ge.u32","setp.gt.u32")||
       !changed("mul.wide.u32 %rd3,%r5,4","mul.wide.u32 %rd3,%r5,3")||
       !changed("add.u64 %rd5,%rd3,%rd2","add.u64 %rd5,%rd1,%rd2")||
       !changed("st.global.f32 [%rd4]","st.global.f32 [%rd5]")||
       !changed("@%p1 bra exit;","@%p1 bra exit; bra exit;")||
       !changed("mul.rn.f32","atom.global.add.f32")||
       !changed("ld.global.f32 %f1,[%rd5]","ld.global.f32 %f1,[%rd5+4]")||
       !changed("ret;","ret; .global .u32 extra;"))return 136;
    // Eight-byte stride with a four-byte access is now a valid
    // sub-element footprint. The launch must still lease count*8.
    auto wider=text;auto pos=wider.find("mul.wide.u32 %rd3,%r5,4");
    if(pos==std::string::npos)return 172;
    wider.replace(pos,std::string_view("mul.wide.u32 %rd3,%r5,4").size(),"mul.wide.u32 %rd3,%r5,8");
    unsigned wider_bytes=0;
    if(!prove_bounded_elementwise_ptx(wider,nullptr,nullptr,&wider_bytes)||wider_bytes!=8)return 172;
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;raw->next=4;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),8192,24,true,true);auto& m=*m_owner;
    auto mod=m.load_ptx(text),fn=m.get_function(mod.handle,"elementwise_test");
    auto a=m.allocate(8),b=m.allocate(8),c=m.allocate(8),d=m.allocate(8),st=m.create_sync(SyncKind::stream);
    const LaunchShape shape{{1,1,1},{2,1,1},0};
    const std::array<KernelArg,3> args{{{ArgKind::buffer,a.handle,0},{ArgKind::buffer,b.handle,0},{ArgKind::u32,2,0}}};
    auto base=raw->context_fences;
    if(fn.status!=MemoryStatus::ok||m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
       m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->context_fences!=base)return 137;
    if(m.collective_copy(a.handle,0,c.handle,0,8)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->context_fences!=base+2)return 138;
  }
  {
    const std::string text=R"ptx(
.version 8.8
.target sm_120
.address_size 64
.visible .entry modern_elementwise(.param .u64 output,.param .u64 input,.param .u32 length){
.reg .b32 %r<7>;
.reg .b64 %rd<10>;
.reg .pred %p<2>;
.reg .f32 %f<3>;
mov.u32 %r1,%ctaid.x;
mov.u32 %r2,%ntid.x;
mov.u32 %r3,%tid.x;
mad.lo.u32 %r4,%r1,%r2,%r3;
ld.param.u32 %r5,[length];
setp.ge.u32 %p1,%r4,%r5;
@%p1 ret;
ld.param.u64 %rd1,[input];
ld.param.u64 %rd2,[output];
cvta.to.global.u64 %rd3,%rd1;
cvta.to.global.u64 %rd4,%rd2;
cvt.u64.u32 %rd5,%r4;
shl.b64 %rd6,%rd5,2;
add.u64 %rd7,%rd3,%rd6;
mad.wide.u32 %rd8,%r4,4,%rd4;
ld.global.f32 %f1,[%rd7];
st.global.f32 [%rd8],%f1;
ret;
}
)ptx";
    if(prove_bounded_elementwise_ptx(text)!=std::optional<std::string_view>{"modern_elementwise"})return 139;
    auto changed=[&](std::string_view from,std::string_view to){
      auto bad=text;auto at=bad.find(from);
      if(at==std::string::npos)return false;
      bad.replace(at,from.size(),to);return !prove_bounded_elementwise_ptx(bad);
    };
    if(!changed(".reg .b32 %r<7>;",".reg .b32 %r<7>; .reg .b32 %r1;")||
       !changed("%rd<10>","%rd<64>")||!changed("%r<7>","%r<4>")||
       !changed("shl.b64 %rd6,%rd5,2","shl.b64 %rd6,%rd5,1")||
       !changed("cvta.to.global.u64 %rd3,%rd1","cvta.to.global.u64 %rd3,%rd5")||
       !changed("mad.wide.u32 %rd8,%r4,4,%rd4","mad.wide.u32 %rd8,%r4,2,%rd4")||
       !changed("@%p1 ret;","@%p0 ret;")||!changed(".version 8.8",".version 99.0"))return 140;
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;raw->next=4;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),8192,24,true,true);auto& m=*m_owner;
    auto mod=m.load_ptx(text),fn=m.get_function(mod.handle,"modern_elementwise");
    auto a=m.allocate(8),b=m.allocate(8),c=m.allocate(8),d=m.allocate(8),st=m.create_sync(SyncKind::stream);
    const LaunchShape shape{{1,1,1},{2,1,1},0};
    const std::array<KernelArg,3> args{{{ArgKind::buffer,a.handle,0},{ArgKind::buffer,b.handle,0},{ArgKind::u32,2,0}}};
    auto base=raw->context_fences;
    if(fn.status!=MemoryStatus::ok||m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
       m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->context_fences!=base)return 141;
  }
  {
    const std::string text=R"ptx(
.version 8.4
.target sm_80
.address_size 64
.visible .entry signed_elementwise(.param .u64 output,.param .u64 input,.param .s32 length){
.reg .s32 %r<7>;
.reg .b64 %rd<6>;
.reg .pred %p<2>;
.reg .f32 %f<2>;
mov.u32 %r1,%ctaid.x;
mov.u32 %r2,%ntid.x;
mov.u32 %r3,%tid.x;
mad.lo.s32 %r4,%r1,%r2,%r3;
ld.param.s32 %r5,[length];
setp.lt.s32 %p1,%r4,%r5;
@%p1 bra body;
ret;
body:
ld.param.u64 %rd1,[input];
ld.param.u64 %rd2,[output];
mul.wide.s32 %rd3,%r4,4;
add.s64 %rd4,%rd1,%rd3;
mad.wide.s32 %rd5,%r4,4,%rd2;
ld.global.f32 %f1,[%rd4];
st.global.f32 [%rd5],%f1;
ret;
}
)ptx";
    bool signed_bounds=false;
    if(prove_bounded_elementwise_ptx(text,&signed_bounds)!=std::optional<std::string_view>{"signed_elementwise"}||!signed_bounds)return 142;
    auto changed=[&](std::string_view from,std::string_view to){
      auto bad=text;auto at=bad.find(from);
      if(at==std::string::npos)return std::string{};
      bad.replace(at,from.size(),to);return bad;
    };
    if(!prove_bounded_elementwise_ptx(changed("@%p1 bra body;\nret;\nbody:","@!%p1 ret;"))||
       prove_bounded_elementwise_ptx(changed("@%p1 bra body;","@!%p1 bra body;"))||
       prove_bounded_elementwise_ptx(changed("@%p1 bra body;\nret;\nbody:","@%p1 ret;"))||
       prove_bounded_elementwise_ptx(changed("ret;\nbody:","mov.u32 %r4,%r5;\nret;\nbody:"))||
       prove_bounded_elementwise_ptx(changed("body:","other:"))||
       prove_bounded_elementwise_ptx(changed("setp.lt.s32","setp.le.s32")))return 143;
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;raw->next=4;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),8192,24,true,true);auto& m=*m_owner;
    auto mod=m.load_ptx(text),fn=m.get_function(mod.handle,"signed_elementwise");
    auto a=m.allocate(8),b=m.allocate(8),c=m.allocate(8),d=m.allocate(8),st=m.create_sync(SyncKind::stream);
    const LaunchShape shape{{1,1,1},{2,1,1},0};
    const std::array<KernelArg,3> args{{{ArgKind::buffer,a.handle,0},{ArgKind::buffer,b.handle,0},{ArgKind::u32,2,0}}};
    auto base=raw->context_fences;
    if(fn.status!=MemoryStatus::ok||m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
       m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->context_fences!=base||m.synchronize(SyncKind::stream,st.handle)!=MemoryStatus::ok)return 144;
    // Fake backend accepts the shape, but it exceeds the proven signed
    // index domain. It must be tracked as opaque, not as a bounded lease.
    auto huge=shape;huge.grid[0]=0x40000001u;
    if(m.launch(fn.handle,st.handle,huge,args)!=MemoryStatus::ok||
       m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->context_fences!=base+2)return 145;
  }
  {
    const std::string text=R"ptx(
.version 8.4
.target sm_80
.address_size 64
.visible .entry diamond_elementwise(.param .u64 output,.param .u64 input,.param .u32 length){
.reg .b32 %r<7>;
.reg .b64 %rd<7>;
.reg .pred %p<3>;
.reg .f32 %f<2>;
mov.u32 %r1,%ctaid.x;
mov.u32 %r2,%ntid.x;
mov.u32 %r3,%tid.x;
mad.lo.u32 %r4,%r1,%r2,%r3;
ld.param.u32 %r5,[length];
setp.ge.u32 %p1,%r4,%r5;
@%p1 bra done;
ld.param.u64 %rd1,[input];
ld.param.u64 %rd2,[output];
setp.eq.u32 %p2,%r1,0;
@%p2 bra alternative;
mul.wide.u32 %rd3,%r4,4;
add.u64 %rd4,%rd1,%rd3;
bra join;
alternative:
mad.wide.u32 %rd4,%r4,4,%rd1;
join:
mad.wide.u32 %rd5,%r4,4,%rd2;
ld.global.f32 %f1,[%rd4];
st.global.f32 [%rd5],%f1;
done:
ret;
}
)ptx";
    if(prove_bounded_elementwise_ptx(text)!=std::optional<std::string_view>{"diamond_elementwise"})return 146;
    auto changed=[&](std::string_view from,std::string_view to){
      auto bad=text;auto at=bad.find(from);if(at==std::string::npos)return std::string{};
      bad.replace(at,from.size(),to);return bad;
    };
    // Divergent provenance at the join, missing definitions, backward
    // edges, invalid targets and executable unguarded exit all fail.
    if(prove_bounded_elementwise_ptx(changed("mad.wide.u32 %rd4,%r4,4,%rd1","mad.wide.u32 %rd4,%r4,4,%rd2"))||
       prove_bounded_elementwise_ptx(changed("mad.wide.u32 %rd4,%r4,4,%rd1","mov.u64 %rd6,%rd1"))||
       !prove_bounded_elementwise_ptx(changed("bra join;","bra alternative;"))||
       prove_bounded_elementwise_ptx(changed("bra join;","bra missing;"))||
       prove_bounded_elementwise_ptx(changed("join:\nmad","join:\njoin:\nmad"))||
       prove_bounded_elementwise_ptx(changed("done:\nret;","done:\nld.global.f32 %f1,[%rd4];\nret;"))||
       prove_bounded_elementwise_ptx(changed("@%p2 bra alternative;","@%p0 bra alternative;")))return 147;
    auto backwards=changed("join:\nmad","join:\nbra alternative;\nmad");
    if(prove_bounded_elementwise_ptx(backwards))return 148;
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;raw->next=4;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),8192,24,true,true);auto& m=*m_owner;
    auto mod=m.load_ptx(text),fn=m.get_function(mod.handle,"diamond_elementwise");
    auto a=m.allocate(8),b=m.allocate(8),c=m.allocate(8),d=m.allocate(8),st=m.create_sync(SyncKind::stream);
    const LaunchShape shape{{1,1,1},{2,1,1},0};
    const std::array<KernelArg,3> args{{{ArgKind::buffer,a.handle,0},{ArgKind::buffer,b.handle,0},{ArgKind::u32,2,0}}};
    auto base=raw->context_fences;
    if(fn.status!=MemoryStatus::ok||m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
       m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->context_fences!=base)return 149;
  }
  {
    const std::string text=R"ptx(
.version 8.4
.target sm_80
.address_size 64
.visible .entry loop_elementwise(.param .u64 output,.param .u64 input,.param .u32 length){
.reg .b32 %r<8>;
.reg .b64 %rd<7>;
.reg .pred %p<3>;
.reg .f32 %f<3>;
mov.u32 %r1,%ctaid.x;
mov.u32 %r2,%ntid.x;
mov.u32 %r3,%tid.x;
mad.lo.u32 %r4,%r1,%r2,%r3;
ld.param.u32 %r5,[length];
setp.ge.u32 %p1,%r4,%r5;
@%p1 ret;
ld.param.u64 %rd1,[input];
ld.param.u64 %rd2,[output];
mad.wide.u32 %rd4,%r4,4,%rd1;
mad.wide.u32 %rd5,%r4,4,%rd2;
mov.u32 %r6,0;
loop:
ld.global.f32 %f1,[%rd4];
ld.global.f32 %f2,[%rd5];
add.rn.f32 %f2,%f1,%f2;
st.global.f32 [%rd5],%f2;
add.u32 %r6,%r6,1;
setp.lt.u32 %p2,%r6,4;
@%p2 bra loop;
ret;
}
)ptx";
    if(prove_bounded_elementwise_ptx(text)!=std::optional<std::string_view>{"loop_elementwise"})return 150;
    auto changed=[&](std::string_view from,std::string_view to){
      auto bad=text;auto at=bad.find(from);if(at==std::string::npos)return std::string{};
      bad.replace(at,from.size(),to);return bad;
    };
    // The first pass is valid, but a backedge carrying a different
    // pointer or index invalidates its invariant on the second pass.
    if(prove_bounded_elementwise_ptx(changed("@%p2 bra loop;","mov.u64 %rd4,%rd2;\n@%p2 bra loop;"))||
       prove_bounded_elementwise_ptx(changed("@%p2 bra loop;","mov.u64 %rd5,%rd4;\n@%p2 bra loop;"))||
       prove_bounded_elementwise_ptx(changed("@%p2 bra loop;","bra loop;"))||
       prove_bounded_elementwise_ptx(changed("@%p2 bra loop;","@%p1 bra loop;"))||
       prove_bounded_elementwise_ptx(changed("mad.wide.u32 %rd4,%r4,4,%rd1","mad.wide.u32 %rd4,%r6,4,%rd1"))||
       prove_bounded_elementwise_ptx(changed("mov.u32 %r6,0;","mov.u32 %r7,0;")))return 151;
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;raw->next=4;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),8192,24,true,true);auto& m=*m_owner;
    auto mod=m.load_ptx(text),fn=m.get_function(mod.handle,"loop_elementwise");
    auto a=m.allocate(8),b=m.allocate(8),c=m.allocate(8),d=m.allocate(8),st=m.create_sync(SyncKind::stream);
    const LaunchShape shape{{1,1,1},{2,1,1},0};
    const std::array<KernelArg,3> args{{{ArgKind::buffer,a.handle,0},{ArgKind::buffer,b.handle,0},{ArgKind::u32,2,0}}};
    auto base=raw->context_fences;
    if(fn.status!=MemoryStatus::ok||m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
       m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->context_fences!=base)return 152;
    if(m.collective_copy(a.handle,0,c.handle,0,8)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->context_fences!=base+2)return 153;
  }
  {
    const std::string text=R"ptx(
.version 8.4
.target sm_80
.address_size 64
.visible .entry stride_elementwise(.param .u64 output,.param .u64 input,.param .u32 length){
.reg .b32 %r<8>;
.reg .b64 %rd<6>;
.reg .pred %p<3>;
.reg .f32 %f<2>;
mov.u32 %r1,%ctaid.x;
mov.u32 %r2,%ntid.x;
mov.u32 %r3,%tid.x;
mad.lo.u32 %r4,%r1,%r2,%r3;
ld.param.u32 %r5,[length];
setp.ge.u32 %p1,%r4,%r5;
@%p1 ret;
mov.u32 %r6,%nctaid.x;
mul.lo.u32 %r7,%r6,%r2;
ld.param.u64 %rd1,[input];
ld.param.u64 %rd2,[output];
loop:
mad.wide.u32 %rd3,%r4,4,%rd1;
mad.wide.u32 %rd4,%r4,4,%rd2;
ld.global.f32 %f1,[%rd3];
st.global.f32 [%rd4],%f1;
add.u32 %r4,%r4,%r7;
setp.lt.u32 %p2,%r4,%r5;
@%p2 bra loop;
ret;
}
)ptx";
    bool signed_bounds=false,stride_bounds=false;
    if(prove_bounded_elementwise_ptx(text,&signed_bounds,&stride_bounds)!=std::optional<std::string_view>{"stride_elementwise"}||
       signed_bounds||!stride_bounds)return 154;
    auto changed=[&](std::string_view from,std::string_view to){
      auto bad=text;auto at=bad.find(from);if(at==std::string::npos)return std::string{};
      bad.replace(at,from.size(),to);return bad;
    };
    if(prove_bounded_elementwise_ptx(changed("setp.lt.u32 %p2,%r4,%r5","setp.lt.u32 %p2,%r3,%r5"))||
       prove_bounded_elementwise_ptx(changed("@%p2 bra loop;","@!%p2 bra loop;"))||
       prove_bounded_elementwise_ptx(changed("setp.lt.u32 %p2,%r4,%r5;","mad.wide.u32 %rd3,%r4,4,%rd1;\nsetp.lt.u32 %p2,%r4,%r5;"))||
       prove_bounded_elementwise_ptx(changed("@%p2 bra loop;","skip:\n@%p2 bra loop;"))||
       prove_bounded_elementwise_ptx(changed("@%p2 bra loop;\nret;","@%p2 bra loop;\nmad.wide.u32 %rd3,%r4,4,%rd1;\nret;"))||
       prove_bounded_elementwise_ptx(changed("mul.lo.u32 %r7,%r6,%r2","mul.lo.u32 %r7,%r1,%r2")))return 155;
    const auto inverted=changed("setp.lt.u32 %p2,%r4,%r5;\n@%p2 bra loop;",
      "setp.ge.u32 %p2,%r4,%r5;\n@!%p2 bra loop;");
    const auto exit_branch=changed("setp.lt.u32 %p2,%r4,%r5;\n@%p2 bra loop;\nret;",
      "setp.ge.u32 %p2,%r4,%r5;\n@%p2 bra done;\nbra loop;\ndone:\nret;");
    const auto exit_ret=changed("setp.lt.u32 %p2,%r4,%r5;\n@%p2 bra loop;\nret;",
      "setp.ge.u32 %p2,%r4,%r5;\n@%p2 ret;\nbra loop;");
    auto compiler_labels=exit_branch;
    for(const auto& names:std::array<std::pair<std::string_view,std::string_view>,2>{{{"loop","$L__BB0_1"},{"done","$L__BB0_2"}}}){
      std::size_t pos=0;while((pos=compiler_labels.find(names.first,pos))!=std::string::npos){
        compiler_labels.replace(pos,names.first.size(),names.second);pos+=names.second.size();
      }
    }
    for(const auto& variant:{inverted,exit_branch,exit_ret,compiler_labels}){
      bool stride=false;
      if(!prove_bounded_elementwise_ptx(variant,nullptr,&stride)||!stride)return 193;
    }
    auto mutate=[](std::string s,std::string_view from,std::string_view to){
      auto at=s.find(from);if(at==std::string::npos)return std::string{};
      s.replace(at,from.size(),to);return s;
    };
    if(prove_bounded_elementwise_ptx(mutate(exit_branch,"@%p2 bra done;","@!%p2 bra done;"))||
       prove_bounded_elementwise_ptx(mutate(exit_branch,"done:\nret;","done:\nmad.wide.u32 %rd3,%r4,4,%rd1;\nret;"))||
       prove_bounded_elementwise_ptx(mutate(exit_ret,"@%p2 ret;\nbra loop;","@%p2 ret;\nskip:\nbra loop;"))||
       prove_bounded_elementwise_ptx(mutate(exit_ret,"@%p2 ret;\nbra loop;","@%p2 ret;\nmad.wide.u32 %rd3,%r4,4,%rd1;\nbra loop;"))||
       prove_bounded_elementwise_ptx(mutate(inverted,"@!%p2 bra loop;","@%p2 bra loop;")))return 194;
    using Profile=BoundedKernelProfile;
    if(!bounded_launch_domain(Profile::verified_grid_stride,16,4)||
       bounded_launch_domain(Profile::verified_grid_stride,16,0xffffffffu)||
       bounded_launch_domain(Profile::verified_signed_grid_stride,16,0x7fffffffu)||
       !bounded_launch_domain(Profile::verified_signed_grid_stride,1,0x7fffffffu))return 156;
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;raw->next=4;
    auto m_owner=std::make_unique<MemorySession>(std::move(f),8192,24,true,true);auto& m=*m_owner;
    auto mod=m.load_ptx(exit_branch),fn=m.get_function(mod.handle,"stride_elementwise");
    auto a=m.allocate(8),b=m.allocate(8),c=m.allocate(8),d=m.allocate(8),st=m.create_sync(SyncKind::stream);
    const LaunchShape shape{{1,1,1},{1,1,1},0};
    const std::array<KernelArg,3> args{{{ArgKind::buffer,a.handle,0},{ArgKind::buffer,b.handle,0},{ArgKind::u32,2,0}}};
    auto base=raw->context_fences;
    if(fn.status!=MemoryStatus::ok||m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
       m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->context_fences!=base||m.synchronize(SyncKind::stream,st.handle)!=MemoryStatus::ok)return 157;
    auto huge=shape;huge.grid[0]=0xffffffffu;
    if(m.launch(fn.handle,st.handle,huge,args)!=MemoryStatus::ok||
       m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->context_fences!=base+2)return 158;
  }
  {
    // Count refers to access units. For v4.b32 each unit is 16 bytes,
    // not four. Narrow sub-accesses must remain inside the same unit.
    const std::string base_ptx=R"ptx(
.version 8.4
.target sm_80
.address_size 64
.visible .entry width_elementwise(.param .u64 output,.param .u64 input,.param .u32 length){
.reg .b32 %r<6>;
.reg .b64 %rd<6>;
.reg .pred %p<2>;
DECL
mov.u32 %r1,%ctaid.x;
mov.u32 %r2,%ntid.x;
mov.u32 %r3,%tid.x;
mad.lo.u32 %r4,%r1,%r2,%r3;
ld.param.u32 %r5,[length];
setp.ge.u32 %p1,%r4,%r5;
@%p1 ret;
ld.param.u64 %rd1,[input];
ld.param.u64 %rd2,[output];
mad.wide.u32 %rd3,%r4,WIDTH,%rd1;
mad.wide.u32 %rd4,%r4,WIDTH,%rd2;
LOAD
STORE
ret;
}
)ptx";
    auto substitute=[](std::string& text,std::string_view from,std::string_view to){
      std::size_t pos=0;
      while((pos=text.find(from,pos))!=std::string::npos){text.replace(pos,from.size(),to);pos+=to.size();}
    };
    struct Case {unsigned width;const char* decl;const char* load;const char* store;};
    const std::array<Case,7> cases{{
      {2,".reg .b16 %rs<2>;","ld.global.b16 %rs1,[%rd3];","st.global.b16 [%rd4],%rs1;"},
      {8,".reg .f64 %fd<2>;","ld.global.f64 %fd1,[%rd3];","st.global.f64 [%rd4],%fd1;"},
      {4,".reg .b16 %rs<3>;","ld.global.v2.b16 {%rs1,%rs2},[%rd3];","st.global.v2.b16 [%rd4],{%rs1,%rs2};"},
      {16,".reg .b32 %r<10>;","ld.global.v4.b32 {%r6,%r7,%r8,%r9},[%rd3];","st.global.v4.b32 [%rd4],{%r6,%r7,%r8,%r9};"},
      {16,".reg .b64 %rf_bits<2>;","ld.global.v2.b64 {%rf_bits0,%rf_bits1},[%rd3];","st.global.v2.b64 [%rd4],{%rf_bits0,%rf_bits1};"},
      {8,".reg .b16 %rs<3>;","ld.global.v2.b16 {%rs1,%rs2},[%rd3+4];","st.global.b16 [%rd4+4],%rs1;\nst.global.b16 [%rd4+6],%rs2;"},
      {16,".reg .b32 %r<10>;","ld.global.b32 %r6,[%rd3+0];\nld.global.b32 %r7,[%rd3+4];","st.global.v2.b32 [%rd4+8],{%r6,%r7};"}
    }};
    for(const auto& test:cases){
      auto text=base_ptx;
      if(test.width==16&&std::string_view(test.decl).starts_with(".reg .b32"))substitute(text,".reg .b32 %r<6>;\n","");
      substitute(text,"DECL",test.decl);substitute(text,"WIDTH",std::to_string(test.width));
      substitute(text,"LOAD",test.load);substitute(text,"STORE",test.store);
      unsigned width=0;
      if(prove_bounded_elementwise_ptx(text,nullptr,nullptr,&width)!=std::optional<std::string_view>{"width_elementwise"}||width!=test.width)return 159;
      // Cache hints must not alter the proved footprint, including
      // vector and mixed-width sub-accesses.
      for(auto hint:{"ca.","cg.","cs.","lu.","cv."}){
        auto cached=text;substitute(cached,"ld.global.",std::string("ld.global.")+hint);
        unsigned dw=0,sw=0;
        if(!prove_bounded_elementwise_ptx(cached,nullptr,nullptr,&dw,nullptr,&sw)||
           dw!=test.width||sw!=test.width)return 202;
      }
      for(auto hint:{"wb.","cg.","cs.","wt."}){
        auto cached=text;substitute(cached,"st.global.",std::string("st.global.")+hint);
        if(!prove_bounded_elementwise_ptx(cached))return 203;
      }
      for(auto hint:{"nc.","volatile.","acquire.gpu.","wb.","cg.ca.","L2::128B."}){
        auto rejected=text;substitute(rejected,"ld.global.",std::string("ld.global.")+hint);
        if(prove_bounded_elementwise_ptx(rejected))return 204;
      }
      for(auto hint:{"ca.","lu.","cv.","release.gpu.","cg.wt."}){
        auto rejected=text;substitute(rejected,"st.global.",std::string("st.global.")+hint);
        if(prove_bounded_elementwise_ptx(rejected))return 205;
      }
      auto bad=text;substitute(bad,"mad.wide.u32 %rd4,%r4,"+std::to_string(test.width),"mad.wide.u32 %rd4,%r4,3");
      unsigned src_width=0;
      if(prove_bounded_elementwise_ptx(bad,nullptr,nullptr,&width,nullptr,&src_width))return 160;
      if(std::string_view(test.load).find("[%rd3+4]")!=std::string_view::npos){
        for(auto invalid:{"[%rd3+1]","[%rd3+16]","[%rd3-4]","[%rd3+%r4]","[%rd3+4294967295]"}){
          auto rejected=text;substitute(rejected,"[%rd3+4]",invalid);
          if(prove_bounded_elementwise_ptx(rejected))return 164;
        }
      }
      if(std::string_view(test.store).find("[%rd4+6]")!=std::string_view::npos){
        auto rejected=text;substitute(rejected,"[%rd4+6]","[%rd4+7]");
        if(prove_bounded_elementwise_ptx(rejected))return 165;
      }
      auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;raw->next=16;
      auto m_owner=std::make_unique<MemorySession>(std::move(f),8192,24,true,true);auto& m=*m_owner;
      auto mod=m.load_ptx(text),fn=m.get_function(mod.handle,"width_elementwise");
      auto a=m.allocate(2*test.width),b=m.allocate(2*test.width),c=m.allocate(8),d=m.allocate(8),st=m.create_sync(SyncKind::stream);
      const LaunchShape shape{{1,1,1},{2,1,1},0};
      std::array<KernelArg,3> args{{{ArgKind::buffer,a.handle,0},{ArgKind::buffer,b.handle,0},{ArgKind::u32,2,0}}};
      auto base=raw->context_fences;
      if(fn.status!=MemoryStatus::ok||m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
         m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||
         raw->scoped_copies!=1||raw->context_fences!=base||m.synchronize(SyncKind::stream,st.handle)!=MemoryStatus::ok)return 161;
      // The original four-byte footprint would undercount a vector.
      args[2].value=3;
      if(m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
         m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||
         raw->scoped_copies!=1||raw->context_fences!=base+2)return 162;
      args[2].value=1;args[0].offset=1;
      if(m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
         m.collective_copy(c.handle,0,d.handle,0,8)!=MemoryStatus::ok||
         raw->scoped_copies!=1||raw->context_fences!=base+4)return 163;
    }
  }
  {
    // Two scalar elements per thread, with a vector fast path and an
    // independently guarded final scalar. Count is in scalar elements.
    const std::string text=R"ptx(
.version 8.4
.target sm_80
.address_size 64
.visible .entry tail_copy(.param .u64 output,.param .u64 input,.param .u32 length){
.reg .b32 %r<10>;
.reg .b64 %rd<5>;
.reg .pred %p<3>;
mov.u32 %r1,%ctaid.x;
mov.u32 %r2,%ntid.x;
mov.u32 %r3,%tid.x;
mad.lo.u32 %r4,%r1,%r2,%r3;
mul.lo.u32 %r4,%r4,2;
ld.param.u32 %r5,[length];
setp.ge.u32 %p1,%r4,%r5;
@%p1 ret;
ld.param.u64 %rd1,[input];
ld.param.u64 %rd2,[output];
mad.wide.u32 %rd3,%r4,4,%rd1;
mad.wide.u32 %rd4,%r4,4,%rd2;
add.u32 %r6,%r4,1;
setp.lt.u32 %p2,%r6,%r5;
@!%p2 bra tail;
ld.global.v2.b32 {%r7,%r8},[%rd3];
st.global.v2.b32 [%rd4],{%r7,%r8};
ret;
tail:
ld.global.b32 %r7,[%rd3];
st.global.b32 [%rd4],%r7;
ret;
}
)ptx";
    unsigned width=0,lanes=0;
    if(prove_bounded_elementwise_ptx(text,nullptr,nullptr,&width,&lanes)!=std::optional<std::string_view>{"tail_copy"}||
       width!=4||lanes!=2)return 166;
    auto changed=[&](std::string_view from,std::string_view to){
      auto bad=text;auto at=bad.find(from);if(at!=std::string::npos)bad.replace(at,from.size(),to);return bad;
    };
    if(prove_bounded_elementwise_ptx(changed("@!%p2 bra tail","@%p2 bra tail"))||
       prove_bounded_elementwise_ptx(changed("setp.lt.u32 %p2,%r6,%r5","setp.lt.u32 %p2,%r4,%r5"))||
       prove_bounded_elementwise_ptx(changed("st.global.b32 [%rd4],%r7","st.global.b32 [%rd4+4],%r7"))||
       prove_bounded_elementwise_ptx(changed("add.u32 %r6,%r4,1","add.u32 %r6,%r4,2")))return 167;
    // Replace the branch fast path with predicated scalar tail
    // instructions. A conditional load cannot initialize the lane
    // outside its predicate; a later store must prove the same bound.
    auto predicated=changed(R"ptx(@!%p2 bra tail;
ld.global.v2.b32 {%r7,%r8},[%rd3];
st.global.v2.b32 [%rd4],{%r7,%r8};
ret;
tail:
ld.global.b32 %r7,[%rd3];
st.global.b32 [%rd4],%r7;
ret;)ptx",R"ptx(ld.global.b32 %r7,[%rd3];
st.global.b32 [%rd4],%r7;
@%p2 ld.global.b32 %r8,[%rd3+4];
@%p2 st.global.b32 [%rd4+4],%r8;
ret;)ptx");
    auto alter=[&](std::string_view from,std::string_view to){
      auto bad=predicated;auto at=bad.find(from);if(at!=std::string::npos)bad.replace(at,from.size(),to);return bad;
    };
    if(prove_bounded_elementwise_ptx(predicated,nullptr,nullptr,&width,&lanes)!=std::optional<std::string_view>{"tail_copy"}||
       width!=4||lanes!=2)return 170;
    // Compiler-generated separate address arithmetic must carry the
    // exact intra-group offset through moves and CFG joins. The tail
    // predicate is still required at the actual access.
    auto shifted=alter(".reg .b64 %rd<5>;",".reg .b64 %rd<8>;");
    auto edit_shifted=[&](std::string_view from,std::string_view to){
      auto at=shifted.find(from);if(at==std::string::npos)return false;
      shifted.replace(at,from.size(),to);return true;
    };
    if(!edit_shifted("@%p2 ld.global.b32 %r8,[%rd3+4];",
      "add.u64 %rd5,%rd3,2;\nadd.u64 %rd5,2,%rd5;\nmov.b64 %rd6,%rd5;\n@%p2 ld.global.b32 %r8,[%rd6];")||
       !edit_shifted("@%p2 st.global.b32 [%rd4+4],%r8;",
      "add.u64 %rd7,%rd4,2;\n@%p2 st.global.b32 [%rd7+2],%r8;")||
       !prove_bounded_elementwise_ptx(shifted))return 195;
    const auto good_shifted=shifted;
    if(!edit_shifted("add.u64 %rd5,2,%rd5;","add.u64 %rd5,3,%rd5;")||
       prove_bounded_elementwise_ptx(shifted))return 196;
    shifted=good_shifted;
    if(!edit_shifted("add.u64 %rd5,2,%rd5;","add.u64 %rd5,6,%rd5;")||
       prove_bounded_elementwise_ptx(shifted))return 197;
    shifted=good_shifted;
    if(!edit_shifted("@%p2 ld.global.b32 %r8,[%rd6];","ld.global.b32 %r8,[%rd6];")||
       prove_bounded_elementwise_ptx(shifted))return 198;
    shifted=good_shifted;
    if(!edit_shifted("add.u64 %rd7,%rd4,2;","add.u64 %rd7,%rd4,%rd1;")||
       prove_bounded_elementwise_ptx(shifted))return 199;
    shifted=good_shifted;
    if(!edit_shifted("@%p2 st.global.b32 [%rd7+2],%r8;","@%p2 st.global.b32 [%rd7+6],%r8;")||
       prove_bounded_elementwise_ptx(shifted))return 200;
    shifted=good_shifted;
    if(!edit_shifted("mov.b64 %rd6,%rd5;",
       "setp.ne.u32 %p1,%r4,0;\n@%p1 bra merge_offset;\nadd.u64 %rd5,%rd3,0;\nmerge_offset:\nmov.b64 %rd6,%rd5;")||
       prove_bounded_elementwise_ptx(shifted))return 201;
    auto cached_tail=alter("@%p2 ld.global.b32","@%p2 ld.global.cg.b32");
    auto cache_pos=cached_tail.find("@%p2 st.global.b32");
    if(cache_pos==std::string::npos)return 206;
    cached_tail.replace(cache_pos,std::string_view("@%p2 st.global.b32").size(),"@%p2 st.global.wb.b32");
    if(!prove_bounded_elementwise_ptx(cached_tail))return 206;
    auto unsafe_cached=cached_tail;
    unsafe_cached.replace(unsafe_cached.find("@%p2 ld.global.cg"),std::string_view("@%p2 ld.global.cg").size(),"ld.global.cg");
    if(prove_bounded_elementwise_ptx(unsafe_cached))return 207;
    auto negated=alter("setp.lt.u32 %p2","setp.ge.u32 %p2");
    for(std::size_t pos=0;(pos=negated.find("@%p2",pos))!=std::string::npos;pos+=5)negated.replace(pos,4,"@!%p2");
    if(!prove_bounded_elementwise_ptx(negated)||
       prove_bounded_elementwise_ptx(alter("@%p2 ld.global","@!%p2 ld.global"))||
       prove_bounded_elementwise_ptx(alter("@%p2 st.global.b32 [%rd4+4]","st.global.b32 [%rd4]"))||
       prove_bounded_elementwise_ptx(alter("@%p2 st.global","@!%p2 st.global"))||
       prove_bounded_elementwise_ptx(alter("@%p2 st.global.b32 [%rd4+4]","st.global.b32 [%rd4+4]"))||
       prove_bounded_elementwise_ptx(alter("@%p2 ld.global.b32 %r8,[%rd3+4];","@%p2 mov.u32 %r8,0;")))return 171;
    auto arithmetic=alter("@%p2 st.global.b32 [%rd4+4],%r8;",
      "@%p2 add.u32 %r8,%r8,1;\n@%p2 sub.u32 %r9,%r8,%r7;\n@%p2 st.global.b32 [%rd4+4],%r9;");
    if(!prove_bounded_elementwise_ptx(arithmetic)||
       prove_bounded_elementwise_ptx(alter("@%p2 st.global.b32 [%rd4+4],%r8;",
         "add.u32 %r8,%r8,1;\n@%p2 st.global.b32 [%rd4+4],%r8;"))||
       prove_bounded_elementwise_ptx(alter("@%p2 st.global.b32 [%rd4+4],%r8;",
         "@%p2 add.u32 %r8,%r4,1;\n@%p2 st.global.b32 [%rd4+4],%r8;")))return 173;
    auto floating=predicated;
    auto swap=[&](std::string_view from,std::string_view to){
      std::size_t pos=0;while((pos=floating.find(from,pos))!=std::string::npos){floating.replace(pos,from.size(),to);pos+=to.size();}
    };
    swap(".reg .pred %p<3>;",".reg .pred %p<3>; .reg .f32 %f<4>;");
    swap("ld.global.b32","ld.global.f32");swap("st.global.b32","st.global.f32");
    swap("%r7","%f1");swap("%r8","%f2");
    swap("@%p2 st.global.f32 [%rd4+4],%f2;","@%p2 mul.rn.f32 %f3,%f2,%f1;\n@%p2 st.global.f32 [%rd4+4],%f3;");
    if(!prove_bounded_elementwise_ptx(floating))return 174;
    auto original_float=floating;
    swap("@%p2 mul.rn.f32 %f3,%f2,%f1;",
         "@%p2 neg.f32 %f3,%f2;\n@%p2 abs.f32 %f3,%f3;\n@%p2 sub.rn.f32 %f3,%f3,%f1;\n@%p2 fma.rn.f32 %f3,%f3,%f2,%f1;");
    if(!prove_bounded_elementwise_ptx(floating))return 177;
    auto fused=floating;
    swap("@%p2 fma.rn.f32","fma.rn.f32");
    if(prove_bounded_elementwise_ptx(floating))return 178;
    floating=fused;swap("%f3,%f3,%f2,%f1","%f3,%f3,%f2,%f0");
    if(prove_bounded_elementwise_ptx(floating))return 179;
    floating=original_float;
    swap("@%p2 mul.rn.f32","mul.rn.f32");
    if(prove_bounded_elementwise_ptx(floating))return 175;
    // Widen and narrow initialized scalar data without changing the
    // launch's common stride. A predicated conversion must not turn
    // skipped data into an unconditional value or an address fact.
    auto converted=original_float;
    auto convert=[&](std::string_view from,std::string_view to){
      auto pos=converted.find(from);if(pos==std::string::npos)return false;
      converted.replace(pos,from.size(),to);return true;
    };
    if(!convert(".reg .f32 %f<4>;",".reg .f32 %f<4>; .reg .b16 %rs<3>; .reg .f64 %fd<2>;")||
       !convert("@%p2 mul.rn.f32 %f3,%f2,%f1;",
         "@%p2 cvt.rn.f16.f32 %rs1,%f2;\n@%p2 cvt.f32.f16 %f3,%rs1;\n@%p2 cvt.f64.f32 %fd1,%f3;\n@%p2 cvt.rn.f32.f64 %f3,%fd1;\n@%p2 cvt.rzi.s32.f32 %r9,%f3;\n@%p2 cvt.rn.f32.s32 %f3,%r9;")||
       !prove_bounded_elementwise_ptx(converted))return 182;
    auto half=converted;
    if(!convert("cvt.rn.f16.f32","cvt.rn.bf16.f32")||!convert("cvt.f32.f16","cvt.f32.bf16")||
       !prove_bounded_elementwise_ptx(converted))return 183;
    converted=half;
    if(!convert("@%p2 cvt.f32.f16","cvt.f32.f16")||prove_bounded_elementwise_ptx(converted))return 184;
    converted=half;
    if(!convert("%f3,%r9","%f3,%r4")||prove_bounded_elementwise_ptx(converted))return 185;
    converted=half;
    if(!convert("%f3,%rs1","%f3,%rs2")||prove_bounded_elementwise_ptx(converted))return 186;
    converted=half;
    if(!convert("@%p2 st.global.f32 [%rd4+4],%f3;","@%p2 cvt.rn.f16.f32 %rs2,%f3;\n@%p2 st.global.b16 [%rd4+4],%rs2;")||
       !prove_bounded_elementwise_ptx(converted))return 187;
    auto annotated=std::string("// generated PTX\n")+fused+"/* EOF */";
    auto at=annotated.find("fma.rn.f32");
    annotated.insert(at,"/* compiler note: } ; */ ");
    if(!prove_bounded_elementwise_ptx(annotated)||
       prove_bounded_elementwise_ptx(annotated+"/*")||
       prove_bounded_elementwise_ptx(annotated+"\n.global .u32 extra;"))return 180;
    annotated.insert(annotated.find("fma.rn.f32")+3,"/**/");
    if(prove_bounded_elementwise_ptx(annotated))return 181;
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;raw->next=16;
    auto owner=std::make_unique<MemorySession>(std::move(f),8192,24,true,true);auto& m=*owner;
    auto mod=m.load_ptx(cached_tail),fn=m.get_function(mod.handle,"tail_copy");
    auto a=m.allocate(16),b=m.allocate(16),c=m.allocate(8),e=m.allocate(8),st=m.create_sync(SyncKind::stream);
    std::array<KernelArg,3> args{{{ArgKind::buffer,a.handle,0},{ArgKind::buffer,b.handle,0},{ArgKind::u32,3,0}}};
    const LaunchShape shape{{1,1,1},{2,1,1},0};
    auto base=raw->context_fences;
    if(fn.status!=MemoryStatus::ok||m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
       m.collective_copy(c.handle,0,e.handle,0,8)!=MemoryStatus::ok||raw->scoped_copies!=1||
       raw->context_fences!=base||m.synchronize(SyncKind::stream,st.handle)!=MemoryStatus::ok)return 168;
    args[0].offset=4;
    if(m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
       m.collective_copy(c.handle,0,e.handle,0,8)!=MemoryStatus::ok||raw->scoped_copies!=1||
       raw->context_fences!=base+2)return 169;
  }
  {
    // FP32 input and packed FP16 output. Each base has a distinct
    // stride, and its full scalar-count interval is leased at launch.
    const std::string text=R"ptx(
.version 8.4
.target sm_80
.address_size 64
.visible .entry narrow_copy(.param .u64 output,.param .u64 input,.param .u32 length){
.reg .b32 %r<6>;
.reg .b64 %rd<8>;
.reg .pred %p<2>;
.reg .f32 %f<2>;
.reg .b16 %rs<2>;
mov.u32 %r1,%ctaid.x;
mov.u32 %r2,%ntid.x;
mov.u32 %r3,%tid.x;
mad.lo.u32 %r4,%r1,%r2,%r3;
ld.param.u32 %r5,[length];
setp.ge.u32 %p1,%r4,%r5;
@%p1 ret;
ld.param.u64 %rd1,[input];
ld.param.u64 %rd2,[output];
mul.wide.u32 %rd3,%r4,4;
add.u64 %rd4,%rd1,%rd3;
mad.wide.u32 %rd5,%r4,2,%rd2;
ld.global.f32 %f1,[%rd4];
cvt.rn.f16.f32 %rs1,%f1;
st.global.b16 [%rd5],%rs1;
ret;
}
)ptx";
    unsigned dst_width=0,src_width=0,lanes=0;
    auto prove=[&](std::string_view p){return prove_bounded_elementwise_ptx(p,nullptr,nullptr,&dst_width,&lanes,&src_width);};
    if(prove(text)!=std::optional<std::string_view>{"narrow_copy"}||dst_width!=2||src_width!=4||lanes!=1||
       prove_bounded_elementwise_ptx(text))return 188;
    auto changed=[&](std::string_view from,std::string_view to){
      auto bad=text;auto pos=bad.find(from);if(pos!=std::string::npos)bad.replace(pos,from.size(),to);return bad;
    };
    if(prove(changed("mul.wide.u32 %rd3,%r4,4","mul.wide.u32 %rd3,%r4,2"))||
       prove(changed("st.global.b16 [%rd5]","st.global.b16 [%rd5+2]"))||
       prove(changed("st.global.b16 [%rd5]","st.global.b16 [%rd4]"))||
       prove(changed("ld.global.f32 %f1,[%rd4];","mad.wide.u32 %rd6,%r4,8,%rd1;\nld.global.f32 %f1,[%rd6];")))return 189;
    auto f=std::make_unique<Fake>(frees);auto* raw=f.get();raw->scoped=true;raw->next=16;
    auto owner=std::make_unique<MemorySession>(std::move(f),8192,24,true,true);auto& m=*owner;
    auto mod=m.load_ptx(text),fn=m.get_function(mod.handle,"narrow_copy");
    // Adjacent, asymmetric buffers are safe. Eight bytes for output
    // and sixteen for input must not be replaced by a common length.
    auto dst=m.allocate(8),src=m.allocate(16),a=m.allocate(8),b=m.allocate(8),st=m.create_sync(SyncKind::stream);
    std::array<KernelArg,3> args{{{ArgKind::buffer,dst.handle,0},{ArgKind::buffer,src.handle,0},{ArgKind::u32,4,0}}};
    const LaunchShape shape{{1,1,1},{4,1,1},0};
    auto base=raw->context_fences;
    if(fn.status!=MemoryStatus::ok||m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
       m.collective_copy(a.handle,0,b.handle,0,8)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->context_fences!=base||m.synchronize(SyncKind::stream,st.handle)!=MemoryStatus::ok)return 190;
    args[1].value=a.handle; // Source now too short, destination still fits.
    if(m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
       m.collective_copy(a.handle,0,b.handle,0,8)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->context_fences!=base+2)return 191;
    args[0].value=src.handle;args[0].offset=8;args[1].value=src.handle;
    if(m.launch(fn.handle,st.handle,shape,args)!=MemoryStatus::ok||
       m.collective_copy(a.handle,0,b.handle,0,8)!=MemoryStatus::ok||
       raw->scoped_copies!=1||raw->context_fences!=base+4)return 192;
  }
  auto usage=ipc_scratch_usage();
  if(usage.charged_bytes!=2*ipc_scratch_bytes||usage.quarantined_bytes!=usage.charged_bytes)return 25;
  return 0;
}

int main(){
  const int result=run_memory_test();
  if(result)std::fprintf(stderr,"memory_session regression failed: %d\n",result);
  return result;
}
