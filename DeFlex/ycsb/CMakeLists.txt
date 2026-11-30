cmake_minimum_required(VERSION 3.16)
project(DeFlexYCSB CXX)

# YCSB on DeFlex: a separate project from TPC-C.  No transaction engine (no
# MVTSO); it only reuses the DeFlex storage layer that the TPC-C project also
# uses (tpcc/src/DeFlexStore, tpcc/net, tpcc/shim), compiled here on its own.
#
#   cmake -S ycsb -B build-ycsb -DCMAKE_BUILD_TYPE=Release && cmake --build build-ycsb -j
#   ctest --test-dir build-ycsb
#   build-ycsb/ycsb_deflex --help

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()
enable_testing()

get_filename_component(DEFLEX_ROOT "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)
include("${DEFLEX_ROOT}/cmake/DeFlexTests.cmake")   # dependencies + deflex_core_ringoram
if(NOT DX_HAVE_CRYPTOPP)
  message(FATAL_ERROR "YCSB on DeFlex needs Crypto++")
endif()

set(DXP "${DEFLEX_ROOT}/pathoram")
set(STORE "${DEFLEX_ROOT}/tpcc")          # shared DeFlex storage layer (DeFlexStore, net, shim)
set(Y "${CMAKE_CURRENT_LIST_DIR}")

add_library(dxy_pathoram STATIC "${DXP}/src/BatchPathORAM.cpp" "${DXP}/src/PathServerProxy.cpp" "${DXP}/src/RingCore.cpp")
target_include_directories(dxy_pathoram PUBLIC "${DXP}/include")
target_link_libraries(dxy_pathoram PUBLIC deflex_core_ringoram Threads::Threads)
dx_flags(dxy_pathoram)

add_library(dxy_store STATIC "${STORE}/src/DeFlexStore.cpp" "${STORE}/net/ShardHost.cpp")
target_include_directories(dxy_store PUBLIC "${STORE}/src" "${STORE}/net" "${STORE}/shim")
target_link_libraries(dxy_store PUBLIC dxy_pathoram)
dx_flags(dxy_store)

# jemalloc, as in the TPC-C binaries (-DDEFLEX_JEMALLOC=OFF to disable)
option(DEFLEX_JEMALLOC "link jemalloc" ON)
set(DX_MALLOC_LIBS "")
if(DEFLEX_JEMALLOC)
  find_library(DX_JEMALLOC_LIB NAMES jemalloc libjemalloc.so.2
               PATHS /usr/lib/x86_64-linux-gnu /usr/lib/aarch64-linux-gnu /usr/local/lib /usr/lib)
  if(DX_JEMALLOC_LIB)
    set(DX_MALLOC_LIBS "-Wl,--no-as-needed" "${DX_JEMALLOC_LIB}" "-Wl,--as-needed")
  else()
    message(WARNING "jemalloc not found (apt install libjemalloc2)")
  endif()
endif()

add_executable(ycsb_deflex "${Y}/YCSB_DeFlex_Main.cpp" "${Y}/baselines/dporam/DpOramStore.cpp")   # (11/05/26) + DP-ORAM baseline
target_include_directories(ycsb_deflex PRIVATE "${Y}/baselines/dporam")
target_link_libraries(ycsb_deflex PRIVATE dxy_store ${DX_MALLOC_LIBS} ${CMAKE_DL_LIBS})
dx_flags(ycsb_deflex)

add_executable(ycsb_trace "${Y}/ycsb_trace.cpp")
target_compile_features(ycsb_trace PRIVATE cxx_std_17)
dx_flags(ycsb_trace)

# the SP node server (same source as the TPC-C one), so build-ycsb is self-contained
add_executable(deflex_sp_server "${STORE}/net/SpServerMain.cpp")
target_link_libraries(deflex_sp_server PRIVATE dxy_store ${DX_MALLOC_LIBS} ${CMAKE_DL_LIBS})
dx_flags(deflex_sp_server)

add_test(NAME ycsb_deflex_verify COMMAND ycsb_deflex --records 20000 --shards 8 --dist zipfian --theta 0.99
         --read-prop 0.5 --inflight 512 --epoch-slots 512 --warmup-s 1 --duration-s 4 --verify 1
         --out "${CMAKE_CURRENT_BINARY_DIR}/ycsb_verify")
set_tests_properties(ycsb_deflex_verify PROPERTIES TIMEOUT 600)

# (11/05/26) DP-ORAM (Root ORAM) baseline: same driver, --system dporam
add_test(NAME ycsb_dporam_verify COMMAND ycsb_deflex --system dporam --records 20000 --shards 8 --dist zipfian --theta 0.99
         --read-prop 0.5 --inflight 512 --epoch-slots 512 --warmup-s 1 --duration-s 4 --verify 1
         --out "${CMAKE_CURRENT_BINARY_DIR}/ycsb_dporam_verify")
set_tests_properties(ycsb_dporam_verify PROPERTIES TIMEOUT 600)
