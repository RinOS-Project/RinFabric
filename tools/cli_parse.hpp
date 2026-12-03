// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <charconv>
#include <string_view>
template<class T> bool parse_number(std::string_view s,T& value){
  if(s.empty())return false;
  auto [end,ec]=std::from_chars(s.data(),s.data()+s.size(),value);
  return ec==std::errc{}&&end==s.data()+s.size();
}
