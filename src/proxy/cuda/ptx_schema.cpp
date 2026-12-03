// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/ptx_schema.hpp>
namespace rinfabric {
namespace {
bool space(char c){return c==' '||c=='\t'||c=='\r'||c=='\n';}
bool ident(char c){return (c>='a'&&c<='z')||(c>='A'&&c<='Z')||(c>='0'&&c<='9')||c=='_'||c=='$'||c=='%'||c=='.';}
struct Lexer {
 std::string_view text;std::size_t pos=0;bool bad=false;
 std::string_view next(){
  for(;;){
   while(pos<text.size()&&space(text[pos]))++pos;
   if(text.substr(pos,2)=="//"){while(pos<text.size()&&text[pos]!='\n')++pos;continue;}
   if(text.substr(pos,2)=="/*"){auto e=text.find("*/",pos+2);if(e==text.npos){bad=true;pos=text.size();return {};}pos=e+2;continue;}
   break;
  }
  if(pos==text.size())return {};
  auto start=pos++;
  if(text[start]=='"'){
   while(pos<text.size()){auto c=text[pos++];if(c=='"' )return text.substr(start,pos-start);if(c=='\\'&&pos<text.size())++pos;}
   bad=true;return {};
  }
  if(ident(text[start]))while(pos<text.size()&&ident(text[pos]))++pos;
  return text.substr(start,pos-start);
 }
};
bool name_token(std::string_view s){
 if(s.empty()||s.front()=='.'||(s.front()>='0'&&s.front()<='9'))return false;
 for(char c:s)if(!ident(c))return false;
 return true;
}
bool alignment(std::string_view s){return s=="1"||s=="2"||s=="4"||s=="8"||s=="16"||s=="32"||s=="64"||s=="128";}
std::optional<ArgKind> parameter(const std::vector<std::string_view>& t){
 if(t.size()<3||t[0]!=".param"||!name_token(t.back()))return {};
 std::size_t i=1;
 if(t[i]==".align"){if(i+2>=t.size()||!alignment(t[i+1]))return {};i+=2;}
 if(i>=t.size()-1)return {};
 auto type=t[i++];
 // Only explicit pointer annotations prove pointer semantics. Unannotated
 // 64-bit integral/bit types may carry addresses, so decline them.
 if(i<t.size()-1&&t[i]==".ptr"){
  if(type!=".u64"&&type!=".b64")return {};
  ++i;
  if(i<t.size()-1){if(t[i]!=".global")return {};++i;}
  if(i<t.size()-1&&t[i]==".align"){if(i+2>=t.size()||!alignment(t[i+1]))return {};i+=2;}
  if(i!=t.size()-1)return {};
  return ArgKind::buffer;
 }
 if(i!=t.size()-1)return {};
 if(type==".u8"||type==".s8"||type==".b8")return ArgKind::u8;
 if(type==".u16"||type==".s16"||type==".b16"||type==".f16")return ArgKind::u16;
 if(type==".u32"||type==".s32"||type==".b32"||type==".f32")return ArgKind::u32;
 if(type==".f64")return ArgKind::u64;
 return {};
}
}
std::optional<std::vector<ArgKind>> ptx_entry_schema(std::string_view text,std::string_view name){
 if(text.empty()||text.size()>max_ptx_bytes||!name_token(name))return {};
 Lexer l{text};std::optional<std::vector<ArgKind>> result;
 bool address64=false;unsigned depth=0;
 for(auto t=l.next();!t.empty();t=l.next()){
  if(t=="{"){++depth;continue;}
  if(t=="}"){if(!depth)return {};--depth;continue;}
  if(depth)continue;
  if(t==".address_size"){if(l.next()!="64")return {};address64=true;continue;}
  if(t!=".entry")continue;
  auto entry=l.next();
  if(entry!=name)continue;
  if(result||l.next()!="(")return {};
  std::vector<ArgKind> schema;
  auto v=l.next();
  if(v!=")"){
   for(;;){
    std::vector<std::string_view> decl;
    while(v!=","&&v!=")"){
     if(v.empty()||decl.size()>=12)return {};
     decl.push_back(v);v=l.next();
    }
    auto k=parameter(decl);
    if(!k||schema.size()>=max_kernel_args)return {};
    schema.push_back(*k);
    if(v==")")break;
    v=l.next();
   }
  }
  result=std::move(schema);
 }
 if(l.bad||depth||!address64)return {};
 return result;
}
}
