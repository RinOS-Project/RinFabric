// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/native_va.hpp>
#include "loader.hpp"
#include <limits>
#include <utility>
namespace rinfabric {
namespace {
using Init=int(RF_CUDA_CALL*)(unsigned);
using Reserve=int(RF_CUDA_CALL*)(std::uint64_t*,std::size_t,std::size_t,std::uint64_t,unsigned long long);
using Free=int(RF_CUDA_CALL*)(std::uint64_t,std::size_t);
}
struct NativeVaReservation::Impl {
 cuda_detail::Library lib;
 Free release=nullptr;
 std::uint64_t base=0;
 std::size_t bytes=0;
 ~Impl(){if(base&&release)release(base,bytes);}
};
NativeVaReservation::NativeVaReservation(std::unique_ptr<Impl> p):impl_(std::move(p)){}
NativeVaReservation::~NativeVaReservation()=default;
std::unique_ptr<NativeVaReservation> NativeVaReservation::reserve(std::uint64_t bytes){
 static_assert(sizeof(void*)==8,"64-bit CUDA ABI required");
 constexpr auto alignment=VirtualAddressSpace::alignment;
 if(bytes<2*alignment||bytes%alignment||bytes>std::numeric_limits<std::size_t>::max())return {};
 auto p=std::make_unique<Impl>();if(!p->lib)return {};
 auto init=p->lib.symbol<Init>("cuInit");
 auto reserve=p->lib.symbol<Reserve>("cuMemAddressReserve");
 p->release=p->lib.symbol<Free>("cuMemAddressFree");
 if(!init||!reserve||!p->release||init(0)!=0)return {};
 std::uint64_t base=0;
 if(reserve(&base,static_cast<std::size_t>(bytes),alignment,0,0)!=0)return {};
 p->base=base;p->bytes=static_cast<std::size_t>(bytes);
 if(!base||base%alignment||bytes>std::numeric_limits<std::uint64_t>::max()-base)return {};
 return std::unique_ptr<NativeVaReservation>(new NativeVaReservation(std::move(p)));
}
std::uint64_t NativeVaReservation::base() const noexcept{return impl_->base;}
std::uint64_t NativeVaReservation::bytes() const noexcept{return impl_->bytes;}
bool NativeVaReservation::configure(VirtualAddressSpace& space) const noexcept{return space.configure_reserved_range(base(),bytes());}
}
