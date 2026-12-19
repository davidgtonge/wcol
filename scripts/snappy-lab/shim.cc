// One entry point per build of Google's snappy, each in its own namespace (`-Dsnappy=...`).
#include <cstddef>
#include "snappy.h"

extern "C" int SHIM(const char* in, size_t n, char* out) {
  return snappy::RawUncompress(in, n, out) ? 1 : 0;
}
