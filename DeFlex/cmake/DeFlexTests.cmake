# DeFlexTests.cmake - build + CTest registration for the DeFlex tests.
#
# Expected layout (relative to DEFLEX_ROOT, default: the parent of this file):
#   include/   Query_Proxy.h Server_Proxy.h Proxy_Protocol.h Relocation.h
#              (+ your project's own headers, e.g. the real RingORAM.h)
#   src/       Query_Proxy.cpp Server_Proxy.cpp Relocation.cpp (+ your own)
#   test/      *_test.cpp, *_audit.cpp, stubs/ (in-memory RingORAM, emp-tool stub)
#   tools/     trace_equivalence/, ringoram_harness/
#
# Standalone:   cmake -S . -B build && cmake --build build -j && ctest --test-dir build -L quick
# In your repo: include(cmake/DeFlexTests.cmake) from the top-level CMakeLists.txt
#               (after project(); needs enable_testing() for ctest).
#
# Every target is prefixed deflex_ so it cannot clash with your own targets.
# The tests never link your production RingORAM / NetIOConnector / Util:
#   * stub tests        : test/stubs (in-memory RingORAM, emp-tool stub)
#   * RingORAM tests    : tools/ringoram_harness/deflex (DeFlex RingORAM) +
#                         tools/ringoram_harness/harness (in-memory NetIOConnector) +
#                         the REAL include/Util.h + src/Util.cpp
# Those directories are put BEFORE include/ on the include path, so your real
# RingORAM.h / NetIOConnector.h in include/ are not picked up (Util.h is).

if(NOT DEFINED DEFLEX_ROOT)
  get_filename_component(DEFLEX_ROOT "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)
endif()

option(DEFLEX_SANITIZE       "Build DeFlex tests with AddressSanitizer + UBSan" OFF)
option(DEFLEX_BUILD_NET_TEST "Build the real-socket test (needs an installed emp-tool)" OFF)

set(DX_INC   "${DEFLEX_ROOT}/include")
set(DX_SRC   "${DEFLEX_ROOT}/src")
set(DX_TEST  "${DEFLEX_ROOT}/test")
set(DX_TOOLS "${DEFLEX_ROOT}/tools")
set(DX_CORE_SOURCES "${DX_SRC}/Relocation.cpp" "${DX_SRC}/Server_Proxy.cpp" "${DX_SRC}/Query_Proxy.cpp")

# ---------------------------------------------------------------- dependencies
# Drop cached library / header paths that no longer exist.  Typical cause:
# `brew upgrade` / `brew cleanup` removed the Cellar version a previous
# configure found (e.g. .../Cellar/openssl@3/3.6.1); FindOpenSSL then reports
# OpenSSL as found but does not create OpenSSL::Crypto.
foreach(_dx_v OPENSSL_CRYPTO_LIBRARY OPENSSL_SSL_LIBRARY OPENSSL_INCLUDE_DIR
              LIB_EAY LIB_EAY_DEBUG LIB_EAY_RELEASE SSL_EAY SSL_EAY_DEBUG SSL_EAY_RELEASE
              DX_CRYPTOPP_LIB DX_CRYPTOPP_INCLUDE DX_EMP_LIB DX_EMP_INCLUDE)
  if(DEFINED CACHE{${_dx_v}} AND ${_dx_v} AND NOT EXISTS "${${_dx_v}}")
    message(STATUS "DeFlex: cached ${_dx_v}=${${_dx_v}} no longer exists - searching again")
    unset(${_dx_v} CACHE)
  endif()
endforeach()
if(APPLE AND NOT OPENSSL_ROOT_DIR)
  execute_process(COMMAND brew --prefix openssl@3 OUTPUT_VARIABLE _dx_ossl
                  OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
  if(_dx_ossl)
    set(OPENSSL_ROOT_DIR "${_dx_ossl}")
  endif()
endif()
find_package(OpenSSL REQUIRED)
if(NOT TARGET OpenSSL::Crypto)
  message(FATAL_ERROR "DeFlex: OpenSSL was found (${OPENSSL_CRYPTO_LIBRARY}) but OpenSSL::Crypto was not created.\n"
                      "Delete the build directory and configure again, e.g.\n"
                      "  rm -rf build && cmake -S . -B build -DOPENSSL_ROOT_DIR=$(brew --prefix openssl@3)")
endif()
message(STATUS "DeFlex: OpenSSL ${OPENSSL_VERSION} at ${OPENSSL_CRYPTO_LIBRARY}")
find_package(Threads REQUIRED)
find_package(Python3 COMPONENTS Interpreter)

set(_dx_hints "")
if(APPLE)
  execute_process(COMMAND brew --prefix OUTPUT_VARIABLE _dx_brew
                  OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
  if(_dx_brew)
    list(APPEND _dx_hints "${_dx_brew}")
  endif()
endif()
find_path(DX_CRYPTOPP_INCLUDE cryptopp/aes.h HINTS ${_dx_hints} PATH_SUFFIXES include)
find_library(DX_CRYPTOPP_LIB NAMES cryptopp crypto++ HINTS ${_dx_hints} PATH_SUFFIXES lib)
if(DX_CRYPTOPP_INCLUDE AND DX_CRYPTOPP_LIB)
  set(DX_HAVE_CRYPTOPP ON)
else()
  set(DX_HAVE_CRYPTOPP OFF)
  message(WARNING "DeFlex: Crypto++ not found (brew install cryptopp) - RingORAM tests are skipped")
endif()

function(dx_flags tgt)
  target_compile_features(${tgt} PRIVATE cxx_std_17)
  if(DEFLEX_SANITIZE)
    target_compile_options(${tgt} PRIVATE -fsanitize=address,undefined -fno-omit-frame-pointer -g -O1)
    target_link_options(${tgt} PRIVATE -fsanitize=address,undefined)
  endif()
  if(NOT MSVC)
    target_compile_options(${tgt} PRIVATE -Wall -Wextra -Wno-unused-parameter)
  endif()
endfunction()

# ---------------------------------------------------------------- stub build
# DeFlex proxies on the in-memory RingORAM stub and the emp-tool stub.
add_library(deflex_core_stub STATIC ${DX_CORE_SOURCES})
target_include_directories(deflex_core_stub BEFORE PUBLIC "${DX_TEST}/stubs" "${DX_INC}")
target_link_libraries(deflex_core_stub PUBLIC OpenSSL::Crypto)
dx_flags(deflex_core_stub)

foreach(t sim_test e2e_test privacy_audit merge_audit pacing_test)
  add_executable(deflex_${t} "${DX_TEST}/${t}.cpp")
  target_link_libraries(deflex_${t} PRIVATE deflex_core_stub)
  dx_flags(deflex_${t})
endforeach()

# ---------------------------------------------------------------- RingORAM build
if(DX_HAVE_CRYPTOPP)
  set(DX_RO_DEFLEX "${DX_TOOLS}/ringoram_harness/deflex")
  set(DX_RO_DEPART "${DX_TOOLS}/ringoram_harness/depart_orig")
  set(DX_RO_HARN   "${DX_TOOLS}/ringoram_harness/harness")
  set(DX_TRACE     "${DX_TOOLS}/trace_equivalence")

  # DeFlex proxies on the DeFlex RingORAM (+ test connector / Util).
  add_library(deflex_core_ringoram STATIC ${DX_CORE_SOURCES} "${DX_RO_DEFLEX}/RingORAM.cpp" "${DX_SRC}/Util.cpp")
  target_include_directories(deflex_core_ringoram BEFORE PUBLIC
      "${DX_RO_DEFLEX}" "${DX_RO_HARN}" "${DX_TRACE}" "${DX_TEST}/stubs" "${DX_INC}" "${DX_CRYPTOPP_INCLUDE}")
  target_link_libraries(deflex_core_ringoram PUBLIC OpenSSL::Crypto "${DX_CRYPTOPP_LIB}")
  dx_flags(deflex_core_ringoram)

  add_executable(deflex_util_test "${DX_TEST}/util_test.cpp" "${DX_SRC}/Util.cpp")
  target_include_directories(deflex_util_test BEFORE PRIVATE "${DX_INC}" "${DX_CRYPTOPP_INCLUDE}")
  target_link_libraries(deflex_util_test PRIVATE "${DX_CRYPTOPP_LIB}" Threads::Threads)
  dx_flags(deflex_util_test)

  add_executable(deflex_m7_bootstrap_test "${DX_TEST}/m7_bootstrap_test.cpp")
  target_link_libraries(deflex_m7_bootstrap_test PRIVATE deflex_core_ringoram)
  dx_flags(deflex_m7_bootstrap_test)

  add_executable(deflex_ringoram_integration "${DX_TEST}/ringoram_integration.cpp")
  target_link_libraries(deflex_ringoram_integration PRIVATE deflex_core_ringoram)
  dx_flags(deflex_ringoram_integration)

  # Parameterised cost benchmark (not a correctness test; see test/deflex_bench.cpp).
  add_executable(deflex_bench "${DX_TEST}/deflex_bench.cpp")
  target_link_libraries(deflex_bench PRIVATE deflex_core_ringoram)
  dx_flags(deflex_bench)

  # RingORAM-only programs, one per RingORAM implementation.
  function(dx_ringoram_exe name ro_dir main_src)
    add_executable(${name} "${ro_dir}/RingORAM.cpp" "${DX_SRC}/Util.cpp" "${main_src}")
    target_include_directories(${name} BEFORE PRIVATE "${ro_dir}" "${DX_RO_HARN}" "${DX_TRACE}" "${DX_INC}" "${DX_CRYPTOPP_INCLUDE}")
    target_link_libraries(${name} PRIVATE "${DX_CRYPTOPP_LIB}")
    dx_flags(${name})
  endfunction()
  dx_ringoram_exe(deflex_ringoram_batch_test   "${DX_RO_DEFLEX}" "${DX_TEST}/ringoram_batch_test.cpp")
  dx_ringoram_exe(deflex_oram_unit_cost        "${DX_RO_DEFLEX}" "${DX_TOOLS}/ringoram_harness/oram_unit_cost.cpp")
  dx_ringoram_exe(deflex_oram_unit_cost_depart "${DX_RO_DEPART}" "${DX_TOOLS}/ringoram_harness/oram_unit_cost.cpp")
  target_compile_definitions(deflex_oram_unit_cost_depart PRIVATE NO_DELETE)
  dx_ringoram_exe(deflex_trace_driver          "${DX_RO_DEFLEX}" "${DX_TRACE}/driver.cpp")
  dx_ringoram_exe(deflex_trace_driver_depart   "${DX_RO_DEPART}" "${DX_TRACE}/driver.cpp")
  target_compile_definitions(deflex_trace_driver_depart PRIVATE DRIVER_NO_DELETE)
endif()

# ---------------------------------------------------------------- real sockets
if(DEFLEX_BUILD_NET_TEST)
  find_path(DX_EMP_INCLUDE emp-tool/emp-tool.h HINTS ${_dx_hints} PATH_SUFFIXES include NO_CMAKE_PATH)
  find_library(DX_EMP_LIB NAMES emp-tool HINTS ${_dx_hints} PATH_SUFFIXES lib)
  if(NOT DX_EMP_INCLUDE OR NOT DX_EMP_LIB)
    message(FATAL_ERROR "DEFLEX_BUILD_NET_TEST=ON but emp-tool was not found (set DX_EMP_INCLUDE / DX_EMP_LIB)")
  endif()
  # Real emp-tool + in-memory RingORAM stub: the stub dir is listed for
  # RingORAM.h only, AFTER the real emp-tool include so <emp-tool/...> is real.
  add_executable(deflex_net_test ${DX_CORE_SOURCES} "${DX_TEST}/net_test.cpp")
  set(_dx_ro_only "${CMAKE_CURRENT_BINARY_DIR}/deflex_ro_stub")
  file(MAKE_DIRECTORY "${_dx_ro_only}")
  configure_file("${DX_TEST}/stubs/RingORAM.h" "${_dx_ro_only}/RingORAM.h" COPYONLY)
  target_include_directories(deflex_net_test BEFORE PRIVATE "${DX_EMP_INCLUDE}" "${_dx_ro_only}" "${DX_INC}")
  target_link_libraries(deflex_net_test PRIVATE "${DX_EMP_LIB}" OpenSSL::SSL OpenSSL::Crypto Threads::Threads)
  target_compile_features(deflex_net_test PRIVATE cxx_std_20)   # emp-tool >= 1.0 needs C++20
  if(CMAKE_SYSTEM_PROCESSOR MATCHES "x86_64|AMD64")
    target_compile_options(deflex_net_test PRIVATE -march=native)
  endif()
endif()

# ---------------------------------------------------------------- CTest
# Labels:  quick (< ~1 min in total)   full (several minutes)   m5 (trace measurement)
if(BUILD_TESTING OR NOT DEFINED BUILD_TESTING)
  add_test(NAME deflex_sim       COMMAND deflex_sim_test)
  add_test(NAME deflex_merge_audit_quick COMMAND deflex_merge_audit 1000000)
  add_test(NAME deflex_privacy_audit_quick COMMAND deflex_privacy_audit 100000 4000)
  set_tests_properties(deflex_sim deflex_merge_audit_quick deflex_privacy_audit_quick PROPERTIES LABELS "quick;full")

  add_test(NAME deflex_e2e           COMMAND deflex_e2e_test)
  add_test(NAME deflex_pacing        COMMAND deflex_pacing_test)
  set_tests_properties(deflex_pacing PROPERTIES LABELS "full" TIMEOUT 900)
  add_test(NAME deflex_merge_audit   COMMAND deflex_merge_audit)
  add_test(NAME deflex_privacy_audit COMMAND deflex_privacy_audit)
  set_tests_properties(deflex_e2e deflex_merge_audit deflex_privacy_audit PROPERTIES LABELS "full" TIMEOUT 1800)

  if(DX_HAVE_CRYPTOPP)
    add_test(NAME deflex_util               COMMAND deflex_util_test)
    add_test(NAME deflex_m7_bootstrap       COMMAND deflex_m7_bootstrap_test)
    add_test(NAME deflex_ringoram_batch       COMMAND deflex_ringoram_batch_test)
    add_test(NAME deflex_ringoram_integration COMMAND deflex_ringoram_integration)
    add_test(NAME deflex_bench_smoke COMMAND deflex_bench --epochs 40 --q 60 --C 120 --alpha 0.3 --b 40 --csv bench_smoke.csv)
    set_tests_properties(deflex_util deflex_m7_bootstrap deflex_ringoram_batch deflex_ringoram_integration deflex_bench_smoke PROPERTIES LABELS "quick;full" TIMEOUT 900)
    if(Python3_FOUND)
      # (M5) on the DeFlex RingORAM: must NOT be rejected.
      add_test(NAME deflex_m5_deflex_ringoram COMMAND sh -c
        "\"$<TARGET_FILE:deflex_trace_driver>\" m5_ops.csv m5_st.csv 24000 64 1000 >/dev/null 2>&1 && \"${Python3_EXECUTABLE}\" \"${DX_TRACE}/analyze.py\" m5_ops.csv m5_st.csv --no-timing")
      # (M5) on the unmodified DePart RingORAM: expected to be REJECTED (exit 1).
      add_test(NAME deflex_m5_depart_ringoram_expected_reject COMMAND sh -c
        "\"$<TARGET_FILE:deflex_trace_driver_depart>\" m5d_ops.csv m5d_st.csv 18000 64 1000 >/dev/null 2>&1; \"${Python3_EXECUTABLE}\" \"${DX_TRACE}/analyze.py\" m5d_ops.csv m5d_st.csv --no-timing; test $? -eq 1")
      add_test(NAME deflex_m5_selftest COMMAND "${Python3_EXECUTABLE}" "${DX_TRACE}/selftest.py")
      set_tests_properties(deflex_m5_deflex_ringoram deflex_m5_depart_ringoram_expected_reject deflex_m5_selftest
                           PROPERTIES LABELS "m5;full" TIMEOUT 1800)
    endif()
  endif()
endif()
