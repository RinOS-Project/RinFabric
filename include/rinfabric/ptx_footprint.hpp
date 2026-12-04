// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/bounded_kernel.hpp>
#include <optional>
#include <cstdint>
namespace rinfabric {
namespace ptx_proof_detail {
enum class Type {none,u16,u32,u64,f32,f64,pred};
enum class Value {none,block,width,thread,grid_width,grid_stride,block_base,index,next_index,count,dst,src,
                  wide_index,offset2,offset4,offset8,offset16,dst_address,dst_address1,dst_address2,dst_address3,dst_address4,dst_address5,dst_address6,dst_address7,dst_address8,dst_address9,dst_address10,dst_address11,dst_address12,dst_address13,dst_address14,dst_address15,
                  src_address,src_address1,src_address2,src_address3,src_address4,src_address5,src_address6,src_address7,src_address8,src_address9,src_address10,src_address11,src_address12,src_address13,src_address14,src_address15,guard,in_bounds,next_in_bounds,next_out_of_bounds,data_pred,float_data,bit_data,
                  tail_index,lane1,lane2,lane3,tail_lt1,tail_lt2,tail_lt3,tail_ge1,tail_ge2,tail_ge3,
                  bit_data2,bit_data3,bit_data4,float_data2,float_data3,float_data4};
struct Register {std::string_view name;Type type=Type::none;Value value=Value::none;};
// Bounded abstract interpreter: a verified initial bounds guard,
// followed by a bounded control-flow graph and loop fixed point.
class Proof {
  std::string_view text_;
  std::array<Register,64> regs_{};
  std::array<std::array<char,64>,64> names_{};
  std::size_t used_=0;
  std::array<std::string_view,3> params_{};
  std::string_view entry_,exit_;
  bool guarded_=false,early_return_=false,read_src_=false,wrote_dst_=false;
  bool signed_bounds_=false,grid_stride_bounds_=false;
  unsigned dst_bytes_=0,src_bytes_=0,tail_lanes_=1,tail_available_=1;
  // Nonzero only while interpreting a potentially skipped data write.
  unsigned conditional_write_lanes_=0;
  static Value conditional_data(Value data,unsigned lanes){
    if(lanes<2||lanes>4)return Value::none;
    const auto first=data==Value::bit_data?Value::bit_data2:Value::float_data2;
    return static_cast<Value>(unsigned(first)+lanes-2);
  }
  // Return the exact source operand count for explicitly supported
  // data-only floating instructions. No prefix-based opcode admission.
  static unsigned float_arithmetic(std::string_view op){
    if(op=="neg.f32"||op=="abs.f32"||op=="neg.f64"||op=="abs.f64")return 1;
    if(op=="add.rn.f32"||op=="mul.rn.f32"||op=="sub.rn.f32"||
       op=="add.rn.f64"||op=="mul.rn.f64"||op=="sub.rn.f64"||
       op=="add.rn.f16"||op=="mul.rn.f16"||op=="sub.rn.f16"||
       op=="add.rn.bf16"||op=="mul.rn.bf16"||op=="sub.rn.bf16")return 2;
    if(op=="fma.rn.f32"||op=="fma.rn.f64"||op=="fma.rn.f16"||op=="fma.rn.bf16")return 3;
    return 0;
  }
  struct Conversion {Type dst=Type::none,src=Type::none;};
  static Conversion data_conversion(std::string_view op){
    // Exact scalar conversion rules. Integer conversions here operate
    // on initialized data only, never on index/count/address facts.
    if(op=="cvt.f32.f16"||op=="cvt.f32.bf16")return {Type::f32,Type::u16};
    if(op=="cvt.rn.f16.f32"||op=="cvt.rn.bf16.f32")return {Type::u16,Type::f32};
    if(op=="cvt.f64.f32")return {Type::f64,Type::f32};
    if(op=="cvt.rn.f32.f64")return {Type::f32,Type::f64};
    if(op=="cvt.rn.f32.s32"||op=="cvt.rn.f32.u32")return {Type::f32,Type::u32};
    if(op=="cvt.rzi.s32.f32"||op=="cvt.rzi.u32.f32")return {Type::u32,Type::f32};
    return {};
  }
  static Value data_kind(Type t){
    return t==Type::f32||t==Type::f64?Value::float_data:Value::bit_data;
  }
  Value written_data(Value data)const{
    return conditional_write_lanes_?conditional_data(data,conditional_write_lanes_):data;
  }
  bool has_data(Value actual,Value expected)const{
    if(actual==expected)return true;
    for(unsigned n=2;n<=tail_available_;++n)
      if(actual==conditional_data(expected,n))return true;
    return false;
  }
  bool bounded_index(Value v)const{return v==(tail_lanes_>1?Value::tail_index:Value::index);}
  static unsigned lane(Value v){return v==Value::lane1?1:v==Value::lane2?2:v==Value::lane3?3:0;}
  static unsigned tail_predicate(Value v){
    if(v>=Value::tail_lt1&&v<=Value::tail_lt3)return 1+unsigned(v)-unsigned(Value::tail_lt1);
    if(v>=Value::tail_ge1&&v<=Value::tail_ge3)return 1+unsigned(v)-unsigned(Value::tail_ge1);
    return 0;
  }
  std::string_view take(){return bounded_detail::token(text_);}
  std::string_view peek()const{auto t=text_;return bounded_detail::token(t);}
  bool expect(std::string_view t){return take()==t;}
  static bool label_name(std::string_view s){
    // NVCC-generated basic-block names such as $L__BB0_1. Do not
    // widen register or entry/parameter naming rules.
    if(s.size()>63)return false;
    if(s.starts_with("$L__"))return name(s.substr(1));
    return name(s);
  }
  static bool name(std::string_view s,bool reg=false){
    if(reg){if(!s.starts_with("%"))return false;s.remove_prefix(1);}
    if(s.empty()||s.size()>63)return false;
    auto letter=[](char c){return (c>='a'&&c<='z')||(c>='A'&&c<='Z')||c=='_';};
    if(!letter(s.front()))return false;
    for(char c:s)if(!letter(c)&&!(c>='0'&&c<='9'))return false;
    // Register spellings are deliberately restricted to ordinary
    // compiler-style numbered registers or the private rf namespace.
    if(reg&&!s.starts_with("rf_")){
      auto p=s.starts_with("rd")||s.starts_with("rs")||s.starts_with("fd")?2u:1u;
      if(s[0]!='r'&&s[0]!='f'&&s[0]!='p')return false;
      if(s.size()<=p)return false;
      for(char c:s.substr(p))if(c<'0'||c>'9')return false;
    }
    return true;
  }
  Register* lookup(std::string_view n){
    for(std::size_t i=0;i<used_;++i)if(regs_[i].name==n)return &regs_[i];
    return nullptr;
  }
  Value value(std::string_view n,Type t){
    auto* r=lookup(n);return r&&r->type==t?r->value:Value::none;
  }
  bool put(std::string_view n,Type t,Value v){
    auto* r=lookup(n);if(!r||r->type!=t||v==Value::none)return false;
    r->value=v;return true;
  }
  static bool pair(Value a,Value b,Value x,Value y){
    return (a==x&&b==y)||(a==y&&b==x);
  }
  static bool u32_literal(std::string_view s)noexcept{
    if(s.empty()||s.size()>10||(s.size()>1&&s.front()=='0'))return false;
    std::uint64_t n=0;
    for(char c:s){if(c<'0'||c>'9')return false;n=n*10+unsigned(c-'0');}
    return n<=0xffffffffu;
  }
  Value scalar_operand(std::string_view n){
    auto v=value(n,Type::u32);
    // A scalar literal is deliberately not an index, pointer or
    // count, and cannot be promoted into one by any transfer rule.
    return guarded_&&u32_literal(n)?Value::bit_data:v;
  }
  static Value offset_value(unsigned bytes){
    switch(bytes){
      case 2:return Value::offset2;case 4:return Value::offset4;
      case 8:return Value::offset8;case 16:return Value::offset16;
      default:return Value::none;
    }
  }
  static unsigned offset_bytes(Value v){
    switch(v){
      case Value::offset2:return 2;case Value::offset4:return 4;
      case Value::offset8:return 8;case Value::offset16:return 16;
      default:return 0;
    }
  }
  unsigned stride_literal(){
    auto n=take();return n=="2"?2:n=="4"?4:n=="8"?8:n=="16"?16:0;
  }
  unsigned shift_literal(){
    auto n=take();return n=="1"?2:n=="2"?4:n=="3"?8:n=="4"?16:0;
  }
  // Each base has a single immutable stride throughout the proof.
  // Offset registers carry their own scale until attached to a base.
  Value address_value(Value base,unsigned bytes){
    if(!bytes||bytes*tail_lanes_>16||(base!=Value::dst&&base!=Value::src))return Value::none;
    auto& width=base==Value::dst?dst_bytes_:src_bytes_;
    if(width&&width!=bytes)return Value::none;
    width=bytes;
    return base==Value::dst?Value::dst_address:Value::src_address;
  }
  static bool dst_address(Value v){return v>=Value::dst_address&&v<=Value::dst_address15;}
  static bool src_address(Value v){return v>=Value::src_address&&v<=Value::src_address15;}
  static bool element_address(Value v){return dst_address(v)||src_address(v);}
  static unsigned address_offset(Value v){
    return unsigned(v)-unsigned(dst_address(v)?Value::dst_address:Value::src_address);
  }
  unsigned address_span(Value v)const{return (dst_address(v)?dst_bytes_:src_bytes_)*tail_lanes_;}
  static std::optional<unsigned> small_offset(std::string_view literal){
    if(!u32_literal(literal)||literal.size()>2)return {};
    unsigned n=0;for(char c:literal)n=n*10+unsigned(c-'0');
    if(n>15)return {};
    return n;
  }
  Value shifted_address(Value v,unsigned increment)const{
    if(!guarded_||!element_address(v))return Value::none;
    const auto total=address_offset(v)+increment;
    if(total>=address_span(v)||total>15)return Value::none;
    return static_cast<Value>(unsigned(dst_address(v)?Value::dst_address:Value::src_address)+total);
  }
  bool finish(){return expect(";");}
  bool parameter(std::size_t i,std::string_view type){
    if(!expect(".param"))return false;
    auto actual=take();
    if(actual!=type){if(i!=2||actual!=".s32")return false;signed_bounds_=true;}
    auto n=take();if(!name(n)||n==entry_)return false;
    for(std::size_t j=0;j<i;++j)if(params_[j]==n)return false;
    params_[i]=n;return true;
  }
  bool declaration(){
    if(!expect(".reg"))return false;
    auto t=take();Type ty=Type::none;
    if(t==".b16"||t==".u16"||t==".s16"||t==".f16"||t==".bf16")ty=Type::u16;
    else if(t==".b32"||t==".u32"||t==".s32")ty=Type::u32;
    else if(t==".b64"||t==".u64"||t==".s64")ty=Type::u64;
    else if(t==".f32")ty=Type::f32;
    else if(t==".f64")ty=Type::f64;
    else if(t==".pred")ty=Type::pred;
    else return false;
    for(;;){
      auto n=take();
      if(peek()=="<"){
        // Expand PTX family names exactly (zero-based decimal suffix).
        // Never permit an explicit declaration or another family to
        // alias a generated register.
        bool prefix=n=="%r"||n=="%rd"||n=="%rs"||n=="%f"||n=="%fd"||n=="%p";
        if(!prefix&&n.starts_with("%rf_")&&n.size()>4&&n.size()<=60){
          prefix=true;for(char c:n.substr(4))if(!((c>='a'&&c<='z')||(c>='A'&&c<='Z')||c=='_'))prefix=false;
        }
        if(!prefix||!expect("<"))return false;
        auto digits=take();unsigned count=0;
        if(digits.empty()||digits.front()=='0'||digits.size()>2)return false;
        for(char c:digits){if(c<'0'||c>'9')return false;count=count*10+unsigned(c-'0');}
        if(!count||count>regs_.size()-used_||!expect(">"))return false;
        for(unsigned i=0;i<count;++i){
          auto& buf=names_[used_];std::size_t length=0;
          for(char c:n)buf[length++]=c;
          if(i>=10)buf[length++]=char('0'+i/10);
          buf[length++]=char('0'+i%10);
          std::string_view generated(buf.data(),length);
          if(lookup(generated))return false;
          regs_[used_++]={generated,ty,Value::none};
        }
      }else{
        if(!name(n,true)||lookup(n)||used_==regs_.size())return false;
        regs_[used_++]={n,ty,Value::none};
      }
      auto sep=take();if(sep==";")return true;if(sep!=",")return false;
    }
  }
  bool instruction(){
    auto op=take();
    if(op=="@"){
      if(guarded_)return false;
      bool inverted=peek()=="!";
      if(inverted)take();
      auto p=value(take(),Type::pred);
      if(p!=Value::guard&&p!=Value::in_bounds)return false;
      const bool exits=(p==Value::guard)!=inverted;
      auto branch=take();
      if(branch=="ret"){
        if(!exits)return false;
        early_return_=true;guarded_=true;return finish();
      }
      if(branch!="bra")return false;
      auto label=take();
      if(!label_name(label)||label==entry_)return false;
      for(auto n:params_)if(n==label)return false;
      if(!finish())return false;
      if(exits){exit_=label;guarded_=true;return true;}
      // In-bounds taken edge: the entire fallthrough must terminate,
      // with no intervening instruction or alternative label. Consume
      // its return and the exact branch target before interpreting the
      // guarded body. No joins, loops or other incoming edges.
      if(!expect("ret")||!finish()||!expect(label)||!expect(":"))return false;
      early_return_=true;guarded_=true;return true;
    }
    if(op=="ld.param.u64"||op=="ld.param.u32"||op=="ld.param.s32"){
      auto d=take();if(!expect(",")||!expect("["))return false;
      auto p=take();if(!expect("]")||!finish())return false;
      if(op=="ld.param.s32")signed_bounds_=true;
      if(op!="ld.param.u64")return p==params_[2]&&put(d,Type::u32,Value::count);
      return put(d,Type::u64,p==params_[0]?Value::dst:p==params_[1]?Value::src:Value::none);
    }
    if(op=="mov.u32"||op=="mov.b32"||op=="mov.s32"){
      auto d=take();if(!expect(","))return false;
      auto a=take();if(!finish())return false;
      auto v=a=="%ctaid.x"?Value::block:a=="%ntid.x"?Value::width:
             a=="%tid.x"?Value::thread:a=="%nctaid.x"?Value::grid_width:scalar_operand(a);
      return put(d,Type::u32,v);
    }
    if(op=="mov.u64"||op=="mov.b64"||op=="cvta.to.global.u64"){
      auto d=take();if(!expect(","))return false;
      auto v=value(take(),Type::u64);if(!finish())return false;
      // CUDA allocation pointers are generic global addresses. Only
      // proven allocation bases or their proven element addresses may
      // be converted; never accept a loaded integer as a pointer.
      if(op=="cvta.to.global.u64"&&v!=Value::dst&&v!=Value::src&&
         !element_address(v))return false;
      return put(d,Type::u64,v);
    }
    if(auto conversion=data_conversion(op);conversion.dst!=Type::none){
      if(!guarded_)return false;
      auto d=take();if(!expect(","))return false;
      auto a=value(take(),conversion.src);
      return finish()&&has_data(a,data_kind(conversion.src))&&
        put(d,conversion.dst,written_data(data_kind(conversion.dst)));
    }
    if(op=="cvt.u64.u32"||op=="cvt.s64.s32"||op=="cvt.u64.s32"){
      if(op!="cvt.u64.u32")signed_bounds_=true;
      auto d=take();if(!expect(","))return false;
      return bounded_index(value(take(),Type::u32))&&finish()&&put(d,Type::u64,Value::wide_index);
    }
    if(op=="shl.b64"){
      auto d=take();if(!expect(","))return false;
      if(value(take(),Type::u64)!=Value::wide_index||!expect(","))return false;
      auto bytes=shift_literal();
      return finish()&&put(d,Type::u64,offset_value(bytes));
    }
    if(op=="mad.wide.u32"||op=="mad.wide.s32"){
      if(op=="mad.wide.s32")signed_bounds_=true;
      auto d=take();if(!expect(","))return false;
      if(!bounded_index(value(take(),Type::u32))||!expect(","))return false;
      auto bytes=stride_literal();if(!bytes||!expect(","))return false;
      auto b=value(take(),Type::u64);
      return finish()&&put(d,Type::u64,address_value(b,bytes));
    }
    if(op=="mad.lo.u32"||op=="mul.lo.u32"||op=="add.u32"||
       op=="mad.lo.s32"||op=="mul.lo.s32"||op=="add.s32"||op=="sub.u32"){
      if(op.ends_with(".s32"))signed_bounds_=true;
      auto d=take();if(!expect(","))return false;
      auto a=scalar_operand(take());if(!expect(","))return false;
      auto operand=take();auto b=scalar_operand(operand);
      if(conditional_write_lanes_){
        // A predicated integer operation must never generate or
        // conditionally mutate an index, count, or pointer fact.
        return (op=="add.u32"||op=="sub.u32")&&
          has_data(a,Value::bit_data)&&has_data(b,Value::bit_data)&&
          finish()&&put(d,Type::u32,written_data(Value::bit_data));
      }
      Value v=Value::none;
      // One unique scaled thread index, established before the initial
      // bounds guard. No preexisting derived addresses or stale guards.
      if(!guarded_&&op=="mul.lo.u32"&&a==Value::index&&(operand=="2"||operand=="4")){
        const unsigned lanes=operand=="2"?2:4;
        if(dst_bytes_||src_bytes_||grid_stride_bounds_||(tail_lanes_!=1&&tail_lanes_!=lanes))return false;
        for(std::size_t j=0;j<used_;++j){
          auto& old=regs_[j].value;
          if(old==Value::wide_index||offset_bytes(old)||element_address(old))return false;
          if(old==Value::guard||old==Value::in_bounds)old=Value::none;
        }
        tail_lanes_=lanes;return finish()&&put(d,Type::u32,Value::tail_index);
      }
      if(guarded_&&tail_lanes_>1&&op=="add.u32"&&a==Value::tail_index&&
         (operand=="1"||operand=="2"||operand=="3")){
        unsigned n=unsigned(operand.front()-'0');if(n>=tail_lanes_)return false;
        return finish()&&put(d,Type::u32,static_cast<Value>(unsigned(Value::lane1)+n-1));
      }
      if(op=="mad.lo.u32"||op=="mad.lo.s32"){
        if(!expect(","))return false;
        auto c=value(take(),Type::u32);
        if(pair(a,b,Value::block,Value::width)&&c==Value::thread)v=Value::index;
      }else if((op=="mul.lo.u32"||op=="mul.lo.s32")&&pair(a,b,Value::block,Value::width))v=Value::block_base;
      else if((op=="mul.lo.u32"||op=="mul.lo.s32")&&pair(a,b,Value::grid_width,Value::width))v=Value::grid_stride;
      else if((op=="add.u32"||op=="add.s32")&&pair(a,b,Value::block_base,Value::thread))v=Value::index;
      else if(guarded_&&tail_lanes_==1&&(op=="add.u32"||op=="add.s32")&&pair(a,b,Value::index,Value::grid_stride)){
        // An incremented index is NOT a valid address operand until
        // the exact comparison and taken edge prove it below count.
        v=Value::next_index;grid_stride_bounds_=true;
      }
      else if(guarded_&&(op=="add.u32"||op=="sub.u32")&&has_data(a,Value::bit_data)&&has_data(b,Value::bit_data))v=Value::bit_data;
      return finish()&&put(d,Type::u32,v);
    }
    if(op=="setp.ge.u32"||op=="setp.lt.u32"||op=="setp.ge.s32"||op=="setp.lt.s32"){
      if(op.ends_with(".s32"))signed_bounds_=true;
      auto d=take();if(!expect(","))return false;
      auto a=value(take(),Type::u32);if(!expect(","))return false;
      auto b=scalar_operand(take());
      if(!finish())return false;
      if(bounded_index(a)&&b==Value::count)
        return put(d,Type::pred,op.starts_with("setp.ge.")?Value::guard:Value::in_bounds);
      if(guarded_&&tail_lanes_>1&&lane(a)&&b==Value::count){
        auto first=op.starts_with("setp.ge.")?Value::tail_ge1:Value::tail_lt1;
        return put(d,Type::pred,static_cast<Value>(unsigned(first)+lane(a)-1));
      }
      if(guarded_&&a==Value::next_index&&b==Value::count)
        return put(d,Type::pred,op.starts_with("setp.lt.")?Value::next_in_bounds:Value::next_out_of_bounds);
      if(guarded_&&a==Value::bit_data&&(b==Value::bit_data||b==Value::count))
        return put(d,Type::pred,Value::data_pred);
      return false;
    }
    if(op=="setp.eq.u32"||op=="setp.ne.u32"){
      auto d=take();if(!expect(","))return false;
      auto a=value(take(),Type::u32);if(!expect(","))return false;
      auto operand=take();auto b=scalar_operand(operand);
      // A data predicate is never proof of the initial bounds guard.
      // Both successors will be checked, independent of its value.
      return finish()&&a!=Value::none&&(b!=Value::none||operand=="0")&&put(d,Type::pred,Value::data_pred);
    }
    if(op=="mul.wide.u32"||op=="mul.wide.s32"){
      if(op=="mul.wide.s32")signed_bounds_=true;
      auto d=take();if(!expect(","))return false;
      auto a=value(take(),Type::u32);if(!expect(","))return false;
      auto bytes=stride_literal();
      return bounded_index(a)&&finish()&&put(d,Type::u64,offset_value(bytes));
    }
    if(op=="add.u64"||op=="add.s64"){
      auto d=take();if(!expect(","))return false;
      auto left=take();auto a=value(left,Type::u64);if(!expect(","))return false;
      auto right=take();auto b=value(right,Type::u64);
      Value v=Value::none;
      if(element_address(a)){
        if(auto n=small_offset(right))v=shifted_address(a,*n);
      }else if(element_address(b)){
        if(auto n=small_offset(left))v=shifted_address(b,*n);
      }else v=offset_bytes(a)?address_value(b,offset_bytes(a)):address_value(a,offset_bytes(b));
      return finish()&&put(d,Type::u64,v);
    }
    if(op.starts_with("ld.global.")||op.starts_with("st.global.")){
      if(!guarded_)return false;
      const bool load=op.starts_with("ld.");
      auto suffix=op.substr(10);
      // PTX cache operators are performance hints, not new address
      // spaces or memory-ordering operations. Admit one exact hint,
      // with the load/store-specific grammar, before vector/type.
      // Noncoherent, volatile, acquire/release and policy operands
      // are deliberately not covered by this proof.
      constexpr std::array<std::string_view,5> load_cache{"ca.","cg.","cs.","lu.","cv."};
      constexpr std::array<std::string_view,4> store_cache{"wb.","cg.","cs.","wt."};
      auto strip_cache=[&](const auto& allowed){
        for(auto hint:allowed)if(suffix.starts_with(hint)){suffix.remove_prefix(hint.size());break;}
      };
      if(load)strip_cache(load_cache);else strip_cache(store_cache);
      unsigned lanes=1;
      if(suffix.starts_with("v2.")){lanes=2;suffix.remove_prefix(3);}
      else if(suffix.starts_with("v4.")){lanes=4;suffix.remove_prefix(3);}
      unsigned scalar_bytes=0;Type type=Type::none;Value data=Value::bit_data;
      if(suffix=="b16"||suffix=="u16"||suffix=="s16"||suffix=="f16"||suffix=="bf16"){scalar_bytes=2;type=Type::u16;}
      else if(suffix=="b32"||suffix=="u32"||suffix=="s32"){scalar_bytes=4;type=Type::u32;}
      else if(suffix=="b64"||suffix=="u64"||suffix=="s64"){scalar_bytes=8;type=Type::u64;}
      else if(suffix=="f32"){scalar_bytes=4;type=Type::f32;data=Value::float_data;}
      else if(suffix=="f64"){scalar_bytes=8;type=Type::f64;data=Value::float_data;}
      else return false;
      // The stride defines the complete element interval. Sub-accesses
      // may be narrower, but must fit entirely inside that interval.
      // Only the already-proven index scale can establish its size.
      const unsigned access_bytes=scalar_bytes*lanes;
      // Validate the access against the actual addressed base below.
      std::array<std::string_view,4> operands{};
      auto registers=[&](){
        if(lanes>1&&!expect("{"))return false;
        for(unsigned i=0;i<lanes;++i){
          if(i&&!expect(","))return false;
          operands[i]=take();
          auto* r=lookup(operands[i]);
          if(!r||r->type!=type)return false;
          for(unsigned j=0;j<i;++j)if(operands[j]==operands[i])return false;
        }
        return lanes==1||expect("}");
      };
      if(load&&(!registers()||!expect(",")))return false;
      if(!expect("["))return false;
      const auto address=value(take(),Type::u64);
      if(!element_address(address))return false;
      const unsigned bytes=dst_address(address)?dst_bytes_:src_bytes_;
      const unsigned span=bytes*tail_lanes_;
      if(!span||span>16||access_bytes>span||span%access_bytes!=0)return false;
      unsigned offset=address_offset(address);
      if(peek()=="+"){
        take();
        auto literal=small_offset(take());if(!literal)return false;
        offset+=*literal;
      }
      // Base and stride are aligned to the complete element at launch.
      // Reject misaligned, negative, dynamic or cross-element offsets.
      const unsigned proven_bytes=bytes*tail_available_;
      if(access_bytes>proven_bytes||offset>proven_bytes-access_bytes||offset%access_bytes||
         !expect("]"))return false;
      if(!load&&(!dst_address(address)||!expect(",")||!registers()))return false;
      if(!finish())return false;
      if(load){
        // A skipped load does not define its destination. Keep only
        // the conditional data fact; never promote it to pointer/index
        // provenance or unconditional data at a CFG join.
        const auto result=written_data(data);
        for(unsigned i=0;i<lanes;++i)if(!put(operands[i],type,result))return false;
        if(src_address(address))read_src_=true;
      }else{
        for(unsigned i=0;i<lanes;++i)if(!has_data(value(operands[i],type),data))return false;
        wrote_dst_=true;
      }
      return true;
    }
    if(auto arity=float_arithmetic(op)){
      auto type=op.ends_with(".f32")?Type::f32:op.ends_with(".f64")?Type::f64:Type::u16;
      auto data=type==Type::u16?Value::bit_data:Value::float_data;
      auto d=take();
      for(unsigned n=0;n<arity;++n)
        if(!expect(",")||!has_data(value(take(),type),data))return false;
      return finish()&&put(d,type,written_data(data));
    }
    return false;
  }
  struct Node {std::string_view text;};
  struct Label {std::string_view name;std::size_t target=0;};
  struct State {
    std::array<Value,64> values{};
    bool reachable=false;
    unsigned available=1;
  };
  bool merge(State& dst)const{
    if(!dst.reachable){
      dst.reachable=true;dst.available=tail_available_;
      for(std::size_t i=0;i<used_;++i)dst.values[i]=regs_[i].value;
      return true;
    }
    bool changed=false;
    if(tail_available_<dst.available){dst.available=tail_available_;changed=true;}
    for(std::size_t i=0;i<used_;++i)
      if(dst.values[i]!=Value::none&&dst.values[i]!=regs_[i].value){
        dst.values[i]=Value::none;changed=true;
      }
    return changed;
  }
  bool run_body(unsigned budget){
    std::array<Node,128> nodes{};
    std::array<Label,32> labels{};
    std::size_t count=0,label_count=0;
    // Parse every statement and label before executing any abstract
    // edge. Source views are borrowed; no per-instruction allocation.
    while(peek()!="}"){
      auto start=text_;auto first=take();if(first.empty())return false;
      if(peek()==":"){
        if(!label_name(first)||first==entry_||label_count==labels.size())return false;
        for(auto p:params_)if(first==p)return false;
        for(std::size_t j=0;j<label_count;++j)if(labels[j].name==first)return false;
        take();labels[label_count++]={first,count};continue;
      }
      if(count>=budget||count==nodes.size())return false;
      auto t=first;bool vector_list=false;
      while(t!=";"){
        if(t.empty()||t==":")return false;
        if(t=="{"){if(vector_list)return false;vector_list=true;}
        if(t=="}"){if(!vector_list)return false;vector_list=false;}
        t=take();
      }
      if(vector_list)return false;
      nodes[count++].text=start.substr(0,start.size()-text_.size());
    }
    if(!expect("}")||!take().empty()||!count)return false;
    for(std::size_t j=0;j<label_count;++j)if(labels[j].target>=count)return false;
    auto target=[&](std::string_view n)->std::optional<std::size_t>{
      for(std::size_t j=0;j<label_count;++j)if(labels[j].name==n)return labels[j].target;
      return {};
    };
    std::optional<std::size_t> outside;
    if(!early_return_){
      outside=target(exit_);
      if(!outside||*outside!=count-1)return false;
      auto t=nodes[*outside].text;
      // The unguarded incoming edge must terminate immediately.
      if(bounded_detail::token(t)!="ret"||bounded_detail::token(t)!=";"||
         !bounded_detail::token(t).empty())return false;
    }
    std::array<State,128> states{};
    std::array<bool,128> dirty{},proved_loop_continuation{};
    auto propagate=[&](std::size_t i){if(merge(states[i]))dirty[i]=true;};
    propagate(0);
    bool returned=false;
    // Each node becomes reachable once and each register fact can
    // subsequently only be lost once. Revisit downstream statements
    // when a backedge weakens a loop invariant; a failed memory proof
    // on any iteration rejects the whole module.
    std::size_t steps=0;
    for(;;){
      std::size_t i=0;while(i<count&&!dirty[i])++i;
      if(i==count)break;
      if(++steps>count*(used_+tail_lanes_+1))return false;
      dirty[i]=false;
      for(std::size_t j=0;j<used_;++j)regs_[j].value=states[i].values[j];
      tail_available_=states[i].available;
      text_=nodes[i].text;auto op=peek();
      if(op=="ret"){
        if(!expect("ret")||!finish()||!take().empty())return false;
        returned=true;continue;
      }
      if(op=="bra"||op=="@"){
        bool conditional=op=="@";
        Value predicate=Value::none;
        bool inverted=false;
        std::string_view predicate_name;
        if(conditional){
          take();if(peek()=="!"){take();inverted=true;}
          predicate_name=take();predicate=value(predicate_name,Type::pred);
          if(predicate!=Value::guard&&predicate!=Value::in_bounds&&predicate!=Value::data_pred&&predicate!=Value::next_in_bounds&&
             predicate!=Value::next_out_of_bounds&&!tail_predicate(predicate))return false;
        }
        // Refine the exact incremented register on the in-bounds edge
        // of an adjacent comparison. Support both predicate polarities,
        // a direct backward branch, or a terminal exit followed by
        // an unlabeled unconditional backward branch.
        if(predicate==Value::next_in_bounds||predicate==Value::next_out_of_bounds){
          if(!i||i+1>=count)return false;
          for(std::size_t j=0;j<label_count;++j)if(labels[j].target==i)return false;
          auto cmp=nodes[i-1].text;
          auto token=[&](){return bounded_detail::token(cmp);};
          auto compare=token();
          const bool lt=compare=="setp.lt.u32"||compare=="setp.lt.s32";
          const bool ge=compare=="setp.ge.u32"||compare=="setp.ge.s32";
          if((!lt&&!ge)||lt!=(predicate==Value::next_in_bounds)||
             token()!=predicate_name||token()!=",")return false;
          auto tested=token();
          if(token()!=",")return false;
          auto bound=token();
          if(token()!=";"||!token().empty()||value(bound,Type::u32)!=Value::count||
             value(tested,Type::u32)!=Value::next_index)return false;
          auto* index=lookup(tested);
          const bool taken_in_bounds=lt!=inverted;
          const auto operation=take();
          if(operation=="bra"){
            auto next=target(take());
            if(!next||!finish()||!take().empty())return false;
            if(taken_in_bounds){
              if(*next>=i)return false;
              index->value=Value::index;propagate(*next);index->value=Value::next_index;
              propagate(i+1);continue;
            }
            if(*next<=i+1)return false;
            auto terminal=nodes[*next].text;
            if(bounded_detail::token(terminal)!="ret"||bounded_detail::token(terminal)!=";"||
               !bounded_detail::token(terminal).empty())return false;
            propagate(*next);
          }else if(operation=="ret"){
            if(taken_in_bounds||!finish()||!take().empty())return false;
            returned=true;
          }else return false;
          // The continuation must be an exact unconditional backedge
          // with no alternate incoming edge that could bypass refinement.
          for(std::size_t j=0;j<label_count;++j)if(labels[j].target==i+1)return false;
          auto continuation=nodes[i+1].text;
          if(bounded_detail::token(continuation)!="bra")return false;
          auto back=target(bounded_detail::token(continuation));
          if(!back||*back>=i||bounded_detail::token(continuation)!=";"||
             !bounded_detail::token(continuation).empty())return false;
          proved_loop_continuation[i+1]=true;
          index->value=Value::index;propagate(i+1);continue;
        }
        // Predicated global memory and restricted data arithmetic are permitted only when
        // the predicate proves a positive tail bound. Its truth means
        // base + lane < count (or the equivalent negated >= test).
        // The bound is local to this instruction, not its successor.
        if(conditional&&peek()!="bra"){
          const auto n=tail_predicate(predicate);
          const bool executes_in_bounds=(predicate>=Value::tail_lt1&&predicate<=Value::tail_lt3)!=inverted;
          const auto predicated_op=peek();
          const bool integer_data=predicated_op=="add.u32"||predicated_op=="sub.u32";
          const bool arithmetic=integer_data||float_arithmetic(predicated_op)||
            data_conversion(predicated_op).dst!=Type::none;
          const bool load=predicated_op.starts_with("ld.global.");
          if(!n||!executes_in_bounds||
             (!load&&!predicated_op.starts_with("st.global.")&&!arithmetic))return false;
          const auto before=tail_available_;
          if(tail_available_<n+1)tail_available_=n+1;
          // Always force the data-only integer path, even when the
          // predicate is already guaranteed true on this CFG edge.
          if((load||arithmetic)&&(before<n+1||integer_data))conditional_write_lanes_=n+1;
          const bool ok=instruction()&&take().empty();
          conditional_write_lanes_=0;tail_available_=before;
          if(!ok||i+1>=count)return false;
          propagate(i+1);continue;
        }
        if(!expect("bra"))return false;
        auto next=target(take());
        if(!next||!finish()||!take().empty())return false;
        if(auto n=tail_predicate(predicate)){
          // All lane predicates refer to the same immutable scaled
          // thread index and original count; only the true in-bounds
          // edge gains bytes. Joins retain the weaker lane guarantee.
          if(*next<=i||i+1>=count)return false;
          const bool taken_in_bounds=(predicate>=Value::tail_lt1&&predicate<=Value::tail_lt3)!=inverted;
          const auto before=tail_available_;
          auto refine=[&](){if(tail_available_<n+1)tail_available_=n+1;};
          if(taken_in_bounds)refine();
          propagate(*next);tail_available_=before;
          if(!taken_in_bounds)refine();
        }else{
          // Scalar-predicate backedges carry no new bounds facts.
          if(*next<=i&&!(conditional&&predicate==Value::data_pred&&i+1<count)&&
             !(!conditional&&proved_loop_continuation[i]))return false;
          propagate(*next);
        }
        if(!conditional)continue;
      }else if(!instruction()||!take().empty())return false;
      if(i+1>=count)return false;
      propagate(i+1);
    }
    for(std::size_t i=0;i<count;++i){
      if(states[i].reachable)continue;
      if(outside&&i==*outside){returned=true;continue;}
      return false;
    }
    return returned&&read_src_&&wrote_dst_&&dst_bytes_&&src_bytes_&&
      dst_bytes_*tail_lanes_<=16&&src_bytes_*tail_lanes_<=16;
  }
public:
  explicit Proof(std::string_view text):text_(text){}
  bool requires_signed_bounds()const noexcept{return signed_bounds_;}
  bool requires_grid_stride_bounds()const noexcept{return grid_stride_bounds_;}
  unsigned element_bytes()const noexcept{return dst_bytes_;}
  unsigned source_bytes()const noexcept{return src_bytes_;}
  unsigned tail_lanes()const noexcept{return tail_lanes_;}
  std::optional<std::string_view> run(){
    if(text_.size()>8192||!bounded_detail::source_ascii(text_)||!expect(".version"))return {};
    // Explicit ISA/target allowlists; the driver still validates actual
    // version/target compatibility. No new instruction semantics are
    // inferred from a version string.
    auto version=take();
    if(version!="6.0"&&version!="6.4"&&version!="7.0"&&version!="7.8"&&
       version!="8.0"&&version!="8.4"&&version!="8.6"&&version!="8.8")return {};
    if(!expect(".target"))return {};
    auto target=take();
    if(target!="sm_50"&&target!="sm_60"&&target!="sm_70"&&target!="sm_75"&&
       target!="sm_80"&&target!="sm_86"&&target!="sm_89"&&target!="sm_90"&&
       target!="sm_100"&&target!="sm_120")return {};
    if(!expect(".address_size")||!expect("64")||!expect(".visible")||!expect(".entry"))return {};
    entry_=take();
    if(!name(entry_)||!expect("(")||!parameter(0,".u64")||!expect(",")||
       !parameter(1,".u64")||!expect(",")||!parameter(2,".u32")||
       !expect(")")||!expect("{"))return {};
    while(peek()==".reg")if(!declaration())return {};
    for(unsigned n=0;n<128;++n){
      if(!instruction())return {};
      if(guarded_)return run_body(127-n)?std::optional<std::string_view>{entry_}:std::nullopt;
    }
    return {};
  }
};
}
// Returns the single proved entry name, borrowed from the supplied source.
// The proof assumes the same launch/interval checks as the fixed profiles.
inline std::optional<std::string_view> prove_bounded_elementwise_ptx(std::string_view text,bool* signed_bounds=nullptr,bool* grid_stride_bounds=nullptr,unsigned* element_bytes=nullptr,unsigned* tail_lanes=nullptr,unsigned* source_bytes=nullptr){
  ptx_proof_detail::Proof proof(text);
  auto entry=proof.run();
  // Legacy callers requesting a single width must not silently
  // accept a proof that needs two independent launch intervals.
  if(entry&&!source_bytes&&proof.element_bytes()!=proof.source_bytes())entry.reset();
  if(signed_bounds)*signed_bounds=entry.has_value()&&proof.requires_signed_bounds();
  if(grid_stride_bounds)*grid_stride_bounds=entry.has_value()&&proof.requires_grid_stride_bounds();
  if(element_bytes)*element_bytes=entry?proof.element_bytes():0;
  if(source_bytes)*source_bytes=entry?proof.source_bytes():0;
  if(tail_lanes)*tail_lanes=entry?proof.tail_lanes():1;
  return entry;
}
}
