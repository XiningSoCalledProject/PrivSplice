cmake_minimum_required(VERSION 3.16)
project(DeFlexTPCC CXX)

# TPC-C on DeFlex.  A separate project: SidePart's transaction layer is copied
# unchanged into sidepart/, the storage interface it calls is shim/, and the
# DeFlex store is src/.  No existing DeFlex or SidePart file is modified.
#
#   cmake -S tpcc -B build-tpcc -DCMAKE_BUILD_TYPE=Release
#   cmake --build build-tpcc -j
#   ctest --test-dir build-tpcc -L tpcc
#   ./build-tpcc/tpcc_deflex --data <tpcc-generator dir> --warehouses 4 ...

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()
enable_testing()

get_filename_component(DEFLEX_ROOT "${CMAKE_CURRENT_LIST_DIR}/.." ABSOLUTE)
include("${DEFLEX_ROOT}/cmake/DeFlexTests.cmake")   # dependencies + deflex_core_ringoram
if(NOT DX_HAVE_CRYPTOPP)
  message(FATAL_ERROR "TPC-C on DeFlex needs Crypto++")
endif()

set(DXP "${DEFLEX_ROOT}/pathoram")
set(TP  "${CMAKE_CURRENT_LIST_DIR}")

add_library(dx_tpcc_pathoram STATIC "${DXP}/src/BatchPathORAM.cpp" "${DXP}/src/PathServerProxy.cpp" "${DXP}/src/RingCore.cpp")
target_include_directories(dx_tpcc_pathoram PUBLIC "${DXP}/include")
target_link_libraries(dx_tpcc_pathoram PUBLIC deflex_core_ringoram Threads::Threads)
dx_flags(dx_tpcc_pathoram)

# SidePart engine (EpochRunner / MVTSO) over the shim storage interface.
add_library(dx_tpcc_engine STATIC "${TP}/sidepart/Queries_Receiving.cpp")
target_include_directories(dx_tpcc_engine BEFORE PUBLIC "${TP}/shim" "${TP}/sidepart")
target_compile_features(dx_tpcc_engine PUBLIC cxx_std_17)
target_link_libraries(dx_tpcc_engine PUBLIC Threads::Threads)
# SidePart's headers aggregate-initialize TxnStage partially (fine, intended).
target_compile_options(dx_tpcc_engine PUBLIC -Wno-missing-field-initializers)

add_library(dx_tpcc_store STATIC "${TP}/src/DeFlexStore.cpp" "${TP}/src/ObladiStore.cpp" "${TP}/net/ShardHost.cpp")
target_include_directories(dx_tpcc_store PUBLIC "${TP}/src" "${TP}/net")
target_link_libraries(dx_tpcc_store PUBLIC dx_tpcc_engine dx_tpcc_pathoram)
dx_flags(dx_tpcc_store)

# jemalloc (10/25/26): glibc malloc grows its per-thread arenas with mprotect,
# which takes the process mm lock for writing; with 64 threads >50% of CPU
# went to the kernel (perf: osq_lock under __x64_sys_mprotect).  Measured on
# the 64-vCPU EC2 box: 845 -> 1205 committed txn/s.  Linked into EVERY binary
# (DeFlex and the Obladi baseline alike).  -DDEFLEX_JEMALLOC=OFF to disable;
# needs the runtime package only (apt install libjemalloc2).
option(DEFLEX_JEMALLOC "link jemalloc into the TPC-C binaries" ON)
set(DX_MALLOC_LIBS "")
if(DEFLEX_JEMALLOC)
  find_library(DX_JEMALLOC_LIB NAMES jemalloc libjemalloc.so.2
               PATHS /usr/lib/x86_64-linux-gnu /usr/lib/aarch64-linux-gnu /usr/local/lib /usr/lib)
  if(DX_JEMALLOC_LIB)
    message(STATUS "TPC-C binaries: jemalloc ${DX_JEMALLOC_LIB}")
    # --no-as-needed: nothing references jemalloc by name; it replaces malloc
    set(DX_MALLOC_LIBS "-Wl,--no-as-needed" "${DX_JEMALLOC_LIB}" "-Wl,--as-needed")
  else()
    message(WARNING "jemalloc not found (apt install libjemalloc2): TPC-C binaries use glibc malloc")
  endif()
endif()

add_executable(tpcc_deflex "${TP}/src/TPCC_DeFlex_Main.cpp")
target_link_libraries(tpcc_deflex PRIVATE dx_tpcc_store ${DX_MALLOC_LIBS} ${CMAKE_DL_LIBS})
dx_flags(tpcc_deflex)

# Obladi baseline: same engine / driver / outputs, batched Ring ORAM storage.
add_executable(tpcc_obladi "${TP}/src/TPCC_Obladi_Main.cpp")
target_link_libraries(tpcc_obladi PRIVATE dx_tpcc_store ${DX_MALLOC_LIBS} ${CMAKE_DL_LIBS})
dx_flags(tpcc_obladi)

# Multi-machine (10/25/26): one SP node (SP + its Ring ORAM storage) per machine.
add_executable(deflex_sp_server "${TP}/net/SpServerMain.cpp")
target_link_libraries(deflex_sp_server PRIVATE dx_tpcc_store ${DX_MALLOC_LIBS} ${CMAKE_DL_LIBS})
dx_flags(deflex_sp_server)

# Multi-machine Obladi baseline: the untrusted ORAM storage server.
add_executable(obladi_storage_server "${TP}/net/StorageServerMain.cpp")
target_link_libraries(obladi_storage_server PRIVATE ${DX_MALLOC_LIBS} Threads::Threads)
target_compile_features(obladi_storage_server PRIVATE cxx_std_17)
dx_flags(obladi_storage_server)

add_executable(tpcc_deflex_test "${TP}/test/tpcc_deflex_test.cpp")
target_link_libraries(tpcc_deflex_test PRIVATE dx_tpcc_store ${DX_MALLOC_LIBS})
dx_flags(tpcc_deflex_test)

add_executable(ring_core_test "${TP}/test/ring_core_test.cpp")
target_link_libraries(ring_core_test PRIVATE dx_tpcc_pathoram ${DX_MALLOC_LIBS})
target_include_directories(ring_core_test PRIVATE "${TP}/net")
dx_flags(ring_core_test)
add_test(NAME ring_core COMMAND ring_core_test)
set_tests_properties(ring_core PROPERTIES LABELS "tpcc" TIMEOUT 600)

add_test(NAME tpcc_deflex_consistency COMMAND tpcc_deflex_test)
set_tests_properties(tpcc_deflex_consistency PROPERTIES LABELS "tpcc" TIMEOUT 1800)
