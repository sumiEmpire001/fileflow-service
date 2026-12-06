#include "fileflow/session.hpp"
#include <cassert>
int main(){ using namespace fileflow; Session s(6,4); std::vector<unsigned char>a={1,2,3}; assert(s.append(0,a)); assert(s.offset()==3); assert(s.append(0,a)); assert(s.offset()==3); std::vector<unsigned char>b={4,5,6}; assert(!s.append(4,b)); assert(s.append(3,b)); assert(s.finish()); assert(!s.append(6,a)); assert(!s.finish()); Session bad(10,0); assert(bad.failed()); Session partial(4); assert(!partial.finish()); return 0; }
