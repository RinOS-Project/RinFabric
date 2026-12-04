// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdlib>
#include <cstring>
namespace rinfabric {
// Unset, empty or unrecognized: retain automatic policy. Explicit 0
// disables; explicit 1 enables/forces a supported alternative.
inline bool optimization_setting(const char* value,bool automatic)noexcept{
  if(value&&std::strcmp(value,"0")==0)return false;
  if(value&&std::strcmp(value,"1")==0)return true;
  return automatic;
}
inline bool optimization_enabled(const char* key,bool automatic=true)noexcept{
  return optimization_setting(std::getenv(key),automatic);
}
}
