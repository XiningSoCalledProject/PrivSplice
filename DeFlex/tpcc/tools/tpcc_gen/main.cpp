#include "TpccGenerator.hpp"
#include <cstdlib>
#include <sys/stat.h>
int main(int c, char** v) { int W = std::atoi(v[1]); mkdir(v[2], 0755); TpccGenerator g(W, v[2]);
 g.generateWarehouses(); g.generateDistricts(); g.generateCustomerAndHistory(); g.generateItems(); g.generateStock(); g.generateOrdersAndOrderLines(); }
