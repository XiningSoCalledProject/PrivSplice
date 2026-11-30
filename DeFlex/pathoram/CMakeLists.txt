cmake_minimum_required(VERSION 3.16)
project(DeFlexPathORAM CXX)

# Batched Path ORAM backend for DeFlex.  A separate project: it reuses the
# existing DeFlex sources and cmake/DeFlexTests.cmake read-only and adds new
# targets only; no existing file is modified.
#
#   cmake -S pathoram -B build-path -DCMAKE_BUILD_TYPE=Release
#   cmake --build build-path -j8
#   ctest --test-dir build-path -L path
#   ./build-path/deflex_bench_oram --oram path ...   (or --oram ring)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()
enable_testing()

get_filename_component(DEFLEX_ROOT "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)
include("${DEFLEX_ROOT}/cmake/DeFlexTests.cmake")   # dependencies + deflex_core_ringoram

if(NOT DX_HAVE_CRYPTOPP)
  message(FATAL_ERROR "DeFlex Path ORAM needs Crypto++ (brew install cryptopp)")
endif()

set(DXP "${CMAKE_CURRENT_LIST_DIR}")

add_library(deflex_pathoram STATIC "${DXP}/src/BatchPathORAM.cpp" "${DXP}/src/PathServerProxy.cpp")
target_include_directories(deflex_pathoram PUBLIC "${DXP}/include")
target_link_libraries(deflex_pathoram PUBLIC deflex_core_ringoram Threads::Threads)   # QP, protocol, Util
dx_flags(deflex_pathoram)

foreach(t path_oram_test path_trace_test deflex_bench_oram)
  add_executable(${t} "${DXP}/test/${t}.cpp")
  target_link_libraries(${t} PRIVATE deflex_pathoram)
  dx_flags(${t})
endforeach()

add_test(NAME path_oram       COMMAND path_oram_test)
add_test(NAME path_trace_m5   COMMAND path_trace_test 3000)
add_test(NAME path_trace_m5_treetop COMMAND path_trace_test 3000 4)
add_test(NAME path_bench_smoke COMMAND deflex_bench_oram --oram path --epochs 40 --q 60 --C 120 --b 40 --csv path_smoke.csv)
add_test(NAME ring_bench_smoke COMMAND deflex_bench_oram --oram ring --epochs 40 --q 60 --C 120 --b 40 --csv ring_smoke.csv)
set_tests_properties(path_oram path_trace_m5 path_trace_m5_treetop path_bench_smoke ring_bench_smoke PROPERTIES LABELS "path" TIMEOUT 900)

# ---------------------------------------------------------------- network deployment
# QP / SP / storage as separate processes over real sockets.  Needs an
# installed emp-tool (the same one on every machine) and seal-oram-netio's
# NetIOConnector (copied unchanged into deploy/netio).
option(DEFLEX_BUILD_NET "Build the networked DeFlex processes (needs emp-tool)" OFF)
if(DEFLEX_BUILD_NET)
  find_path(DX_EMP_INCLUDE emp-tool/emp-tool.h HINTS ${_dx_hints} PATH_SUFFIXES include NO_CMAKE_PATH)
  find_library(DX_EMP_LIB NAMES emp-tool HINTS ${_dx_hints} PATH_SUFFIXES lib)
  if(NOT DX_EMP_INCLUDE OR NOT DX_EMP_LIB)
    message(FATAL_ERROR "DEFLEX_BUILD_NET=ON but emp-tool was not found (pass -DDX_EMP_INCLUDE=... -DDX_EMP_LIB=...)")
  endif()
  set(DXD "${DXP}/deploy")
  function(dx_net tgt)
    target_compile_features(${tgt} PRIVATE cxx_std_20)          # emp-tool >= 1.0
    if(CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
      target_compile_options(${tgt} PRIVATE -march=native)
    endif()
    target_link_libraries(${tgt} PRIVATE "${DX_EMP_LIB}" OpenSSL::SSL OpenSSL::Crypto Threads::Threads)
  endfunction()

  add_executable(deflex_storage_server "${DXD}/storage_server.cpp")
  target_include_directories(deflex_storage_server BEFORE PRIVATE "${DXD}" "${DX_EMP_INCLUDE}" "${DX_INC}")
  dx_net(deflex_storage_server)

  add_executable(deflex_sp_server "${DXD}/sp_server.cpp" "${DXP}/src/BatchPathORAM.cpp" "${DXP}/src/PathServerProxy.cpp"
                 "${DX_SRC}/Util.cpp" "${DXD}/netio/NetIOConnector.cpp")
  target_include_directories(deflex_sp_server BEFORE PRIVATE "${DXD}/netio" "${DXD}" "${DXP}/include" "${DX_EMP_INCLUDE}"
                             "${DX_INC}" "${DX_CRYPTOPP_INCLUDE}")
  target_link_libraries(deflex_sp_server PRIVATE "${DX_CRYPTOPP_LIB}")
  # ServerConnector.h uses uint32_t without <cstdint> (fine with libc++, not
  # with libstdc++); force-include it instead of editing the connector files.
  target_compile_options(deflex_sp_server PRIVATE -include cstdint)
  dx_net(deflex_sp_server)

  add_executable(deflex_qp_net "${DXD}/qp_net.cpp" "${DX_SRC}/Query_Proxy.cpp" "${DX_SRC}/Relocation.cpp")
  target_include_directories(deflex_qp_net BEFORE PRIVATE "${DXD}" "${DX_EMP_INCLUDE}" "${DX_INC}")
  dx_net(deflex_qp_net)
endif()
