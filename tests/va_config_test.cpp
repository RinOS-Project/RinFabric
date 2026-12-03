// SPDX-License-Identifier: Apache-2.0
#include <rinfabric/va_config.hpp>
using namespace rinfabric;
int main(){
 if(parse_va_bytes("")!=0||parse_va_bytes("131072")!=131072||parse_va_bytes("1073741824")!=1073741824)return 1;
 for(auto bad:{"0","1","65536","131073","-131072","+131072"," 131072","131072 ","1GiB","18446744073709551616","35184372154368"})if(parse_va_bytes(bad))return 2;
 return 0;
}
