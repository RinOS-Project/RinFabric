// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <rinfabric/bounded_kernel.hpp>
#include <optional>
#include <cstdint>
namespace rinfabric {
namespace ptx_proof_detail {
enum class Type {none,u32,u64,f32,pred};
enum class Value {none,block,width,thread,grid_width,grid_stride,block_base,index,next_index,count,dst,src,
                  wide_index,offset,dst_address,src_address,guard,in_bounds,next_in_bounds,data_pred,float_data,bit_data};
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
  std::string_view take(){return bounded_detail::token(text_);}
  std::string_view peek()const{auto t=text_;return bounded_detail::token(t);}
  bool expect(std::string_view t){return take()==t;}
  static bool name(std::string_view s,bool reg=false){
    if(reg){if(!s.starts_with("%"))return false;s.remove_prefix(1);}
    if(s.empty()||s.size()>63)return false;
    auto letter=[](char c){return (c>='a'&&c<='z')||(c>='A'&&c<='Z')||c=='_';};
    if(!letter(s.front()))return false;
    for(char c:s)if(!letter(c)&&!(c>='0'&&c<='9'))return false;
    // Register spellings are deliberately restricted to ordinary
    // compiler-style numbered registers or the private rf namespace.
    if(reg&&!s.starts_with("rf_")){
      auto p=s.starts_with("rd")?2u:1u;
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
    if(t==".b32"||t==".u32"||t==".s32")ty=Type::u32;
    else if(t==".b64"||t==".u64"||t==".s64")ty=Type::u64;
    else if(t==".f32")ty=Type::f32;
    else if(t==".pred")ty=Type::pred;
    else return false;
    for(;;){
      auto n=take();
      if(peek()=="<"){
        // Expand PTX family names exactly (zero-based decimal suffix).
        // Never permit an explicit declaration or another family to
        // alias a generated register.
        bool prefix=n=="%r"||n=="%rd"||n=="%f"||n=="%p";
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
      if(!name(label)||label==entry_)return false;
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
         v!=Value::dst_address&&v!=Value::src_address)return false;
      return put(d,Type::u64,v);
    }
    if(op=="cvt.u64.u32"||op=="cvt.s64.s32"||op=="cvt.u64.s32"){
      if(op!="cvt.u64.u32")signed_bounds_=true;
      auto d=take();if(!expect(","))return false;
      return value(take(),Type::u32)==Value::index&&finish()&&put(d,Type::u64,Value::wide_index);
    }
    if(op=="shl.b64"){
      auto d=take();if(!expect(","))return false;
      return value(take(),Type::u64)==Value::wide_index&&expect(",")&&expect("2")&&finish()&&put(d,Type::u64,Value::offset);
    }
    if(op=="mad.wide.u32"||op=="mad.wide.s32"){
      if(op=="mad.wide.s32")signed_bounds_=true;
      auto d=take();if(!expect(","))return false;
      if(value(take(),Type::u32)!=Value::index||!expect(",")||!expect("4")||!expect(","))return false;
      auto b=value(take(),Type::u64);
      return finish()&&put(d,Type::u64,b==Value::dst?Value::dst_address:b==Value::src?Value::src_address:Value::none);
    }
    if(op=="mad.lo.u32"||op=="mul.lo.u32"||op=="add.u32"||
       op=="mad.lo.s32"||op=="mul.lo.s32"||op=="add.s32"||op=="sub.u32"){
      if(op.ends_with(".s32"))signed_bounds_=true;
      auto d=take();if(!expect(","))return false;
      auto a=scalar_operand(take());if(!expect(","))return false;
      auto b=scalar_operand(take());
      Value v=Value::none;
      if(op=="mad.lo.u32"||op=="mad.lo.s32"){
        if(!expect(","))return false;
        auto c=value(take(),Type::u32);
        if(pair(a,b,Value::block,Value::width)&&c==Value::thread)v=Value::index;
      }else if((op=="mul.lo.u32"||op=="mul.lo.s32")&&pair(a,b,Value::block,Value::width))v=Value::block_base;
      else if((op=="mul.lo.u32"||op=="mul.lo.s32")&&pair(a,b,Value::grid_width,Value::width))v=Value::grid_stride;
      else if((op=="add.u32"||op=="add.s32")&&pair(a,b,Value::block_base,Value::thread))v=Value::index;
      else if(guarded_&&(op=="add.u32"||op=="add.s32")&&pair(a,b,Value::index,Value::grid_stride)){
        // An incremented index is NOT a valid address operand until
        // the exact comparison and taken edge prove it below count.
        v=Value::next_index;grid_stride_bounds_=true;
      }
      else if(guarded_&&(op=="add.u32"||op=="sub.u32")&&a==Value::bit_data&&b==Value::bit_data)v=Value::bit_data;
      return finish()&&put(d,Type::u32,v);
    }
    if(op=="setp.ge.u32"||op=="setp.lt.u32"||op=="setp.ge.s32"||op=="setp.lt.s32"){
      if(op.ends_with(".s32"))signed_bounds_=true;
      auto d=take();if(!expect(","))return false;
      auto a=value(take(),Type::u32);if(!expect(","))return false;
      auto b=scalar_operand(take());
      if(!finish())return false;
      if(a==Value::index&&b==Value::count)
        return put(d,Type::pred,op.starts_with("setp.ge.")?Value::guard:Value::in_bounds);
      if(guarded_&&a==Value::next_index&&b==Value::count&&op.starts_with("setp.lt."))
        return put(d,Type::pred,Value::next_in_bounds);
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
      auto a=value(take(),Type::u32);if(!expect(",")||!expect("4")||!finish())return false;
      return a==Value::index&&put(d,Type::u64,Value::offset);
    }
    if(op=="add.u64"||op=="add.s64"){
      auto d=take();if(!expect(","))return false;
      auto a=value(take(),Type::u64);if(!expect(","))return false;
      auto b=value(take(),Type::u64);
      auto v=pair(a,b,Value::dst,Value::offset)?Value::dst_address:
             pair(a,b,Value::src,Value::offset)?Value::src_address:Value::none;
      return finish()&&put(d,Type::u64,v);
    }
    if(op=="ld.global.f32"||op=="ld.global.b32"||op=="ld.global.u32"){
      if(!guarded_)return false;
      auto d=take();if(!expect(",")||!expect("["))return false;
      auto a=value(take(),Type::u64);
      if((a!=Value::src_address&&a!=Value::dst_address)||!expect("]")||!finish())return false;
      if(a==Value::src_address)read_src_=true;
      return op=="ld.global.f32"?put(d,Type::f32,Value::float_data):put(d,Type::u32,Value::bit_data);
    }
    if(op=="add.rn.f32"||op=="mul.rn.f32"){
      auto d=take();if(!expect(","))return false;
      auto a=value(take(),Type::f32);if(!expect(","))return false;
      auto b=value(take(),Type::f32);
      return finish()&&a==Value::float_data&&b==Value::float_data&&put(d,Type::f32,Value::float_data);
    }
    if(op=="st.global.f32"||op=="st.global.b32"||op=="st.global.u32"){
      if(!guarded_||!expect("["))return false;
      auto a=value(take(),Type::u64);if(a!=Value::dst_address||!expect("]")||!expect(","))return false;
      auto v=op=="st.global.f32"?value(take(),Type::f32):value(take(),Type::u32);
      if(v!=(op=="st.global.f32"?Value::float_data:Value::bit_data)||!finish())return false;
      wrote_dst_=true;return true;
    }
    return false;
  }
  struct Node {std::string_view text;};
  struct Label {std::string_view name;std::size_t target=0;};
  struct State {
    std::array<Value,64> values{};
    bool reachable=false;
  };
  bool merge(State& dst)const{
    if(!dst.reachable){
      dst.reachable=true;
      for(std::size_t i=0;i<used_;++i)dst.values[i]=regs_[i].value;
      return true;
    }
    bool changed=false;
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
        if(!name(first)||first==entry_||label_count==labels.size())return false;
        for(auto p:params_)if(first==p)return false;
        for(std::size_t j=0;j<label_count;++j)if(labels[j].name==first)return false;
        take();labels[label_count++]={first,count};continue;
      }
      if(count>=budget||count==nodes.size())return false;
      auto t=first;
      while(t!=";"){
        if(t.empty()||t=="{"||t=="}"||t==":")return false;
        t=take();
      }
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
    std::array<bool,128> dirty{};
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
      if(++steps>count*(used_+1))return false;
      dirty[i]=false;
      for(std::size_t j=0;j<used_;++j)regs_[j].value=states[i].values[j];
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
          if(predicate!=Value::guard&&predicate!=Value::in_bounds&&predicate!=Value::data_pred&&predicate!=Value::next_in_bounds)return false;
        }
        if(!expect("bra"))return false;
        auto next=target(take());
        if(!next||!finish()||!take().empty())return false;
        if(predicate==Value::next_in_bounds){
          // The immediately preceding comparison must define this exact
          // predicate. No label may enter at the branch, bypassing the
          // comparison. Refine only its tested register, only on the
          // positive taken backedge. The fallthrough remains unproved.
          if(inverted||!i||*next>=i||i+1>=count)return false;
          for(std::size_t j=0;j<label_count;++j)if(labels[j].target==i)return false;
          auto cmp=nodes[i-1].text;
          auto token=[&](){return bounded_detail::token(cmp);};
          auto compare=token();
          if((compare!="setp.lt.u32"&&compare!="setp.lt.s32")||
             token()!=predicate_name||token()!=",")return false;
          auto tested=token();
          if(token()!=",")return false;
          auto bound=token();
          if(token()!=";"||!token().empty()||value(bound,Type::u32)!=Value::count||
             value(tested,Type::u32)!=Value::next_index)return false;
          auto* index=lookup(tested);
          index->value=Value::index;propagate(*next);index->value=Value::next_index;
        }else{
          // Scalar-predicate backedges carry no new bounds facts.
          if(*next<=i&&(!conditional||predicate!=Value::data_pred||i+1>=count))return false;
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
    return returned&&read_src_&&wrote_dst_;
  }
public:
  explicit Proof(std::string_view text):text_(text){}
  bool requires_signed_bounds()const noexcept{return signed_bounds_;}
  bool requires_grid_stride_bounds()const noexcept{return grid_stride_bounds_;}
  std::optional<std::string_view> run(){
    if(text_.size()>8192||!expect(".version"))return {};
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
inline std::optional<std::string_view> prove_bounded_elementwise_ptx(std::string_view text,bool* signed_bounds=nullptr,bool* grid_stride_bounds=nullptr){
  ptx_proof_detail::Proof proof(text);
  auto entry=proof.run();
  if(signed_bounds)*signed_bounds=entry.has_value()&&proof.requires_signed_bounds();
  if(grid_stride_bounds)*grid_stride_bounds=entry.has_value()&&proof.requires_grid_stride_bounds();
  return entry;
}
}
