#pragma once
#include <fstream>
#include <iomanip>
#include <string>
#include <array>
#include <cstring>
namespace csv {
struct Precision { int p; explicit Precision(int x) : p(x) {} };
struct EndlT {}; static EndlT endl;
class CsvWriter {
  std::ofstream f; bool first = true; int prec = 2;
 public:
  explicit CsvWriter(const std::string& p) : f(p) {}
  CsvWriter& operator<<(Precision p) { prec = p.p; return *this; }
  CsvWriter& operator<<(EndlT) { f << '\n'; first = true; return *this; }
  CsvWriter& operator<<(float v) { sep(); f << std::fixed << std::setprecision(prec) << v; return *this; }
  CsvWriter& operator<<(double v) { sep(); f << std::fixed << std::setprecision(prec) << v; return *this; }
  template <size_t N> CsvWriter& operator<<(const std::array<char, N>& a) { sep(); f.write(a.data(), strnlen(a.data(), N)); return *this; }
  template <class T> CsvWriter& operator<<(const T& v) { sep(); f << v; return *this; }
 private:
  void sep() { if (!first) f << ','; first = false; }
};
}
