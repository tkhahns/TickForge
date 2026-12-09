// "--key value" and "--flag" command-line parsing, and nothing more.
#pragma once
#include <cstdlib>
#include <cstring>

namespace tf {

inline const char* arg(int argc, char** argv, const char* key, const char* def) {
  for (int i = 1; i + 1 < argc; ++i)
    if (!std::strcmp(argv[i], key)) return argv[i + 1];
  return def;
}
inline double argf(int argc, char** argv, const char* key, double def) {
  const char* v = arg(argc, argv, key, nullptr);
  return v ? std::atof(v) : def;
}
inline long long argi(int argc, char** argv, const char* key, long long def) {
  const char* v = arg(argc, argv, key, nullptr);
  return v ? std::atoll(v) : def;
}
inline bool flag(int argc, char** argv, const char* key) {
  for (int i = 1; i < argc; ++i)
    if (!std::strcmp(argv[i], key)) return true;
  return false;
}

}  // namespace tf
