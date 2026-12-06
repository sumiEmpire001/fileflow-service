#pragma once
#include <algorithm>
#include <cstddef>
#include <string>
#include <vector>
namespace fileflow {
class Session {
 std::size_t expected_, offset_, max_chunk_; bool complete_, failed_; std::vector<unsigned char> last_; std::size_t last_offset_;
public:
 Session(std::size_t expected, std::size_t max_chunk=4096):expected_(expected),offset_(0),max_chunk_(max_chunk),complete_(false),failed_(false),last_offset_(0) { if(expected>64u*1024u*1024u || max_chunk==0 || max_chunk>1024u*1024u) failed_=true; }
 bool append(std::size_t offset,const std::vector<unsigned char>& bytes) {
  if(failed_||complete_||bytes.empty()||bytes.size()>max_chunk_) return false;
  if(offset==last_offset_ && bytes==last_ && offset<offset_) return true;
  if(offset!=offset_ || bytes.size()>expected_-offset_) return false;
  last_offset_=offset; last_=bytes; offset_+=bytes.size(); return true;
 }
 bool finish(){ if(failed_||complete_||offset_!=expected_) return false; complete_=true; return true; }
 std::size_t offset() const{return offset_;} bool complete() const{return complete_;} bool failed() const{return failed_;}
};
}
