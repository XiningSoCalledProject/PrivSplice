cmake_minimum_required(VERSION 3.16)
project(DeFlexTests CXX)

# Standalone build of the DeFlex tests (layout: include/ src/ test/ tools/).
# Inside an existing project, include(cmake/DeFlexTests.cmake) instead.
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

enable_testing()
include(cmake/DeFlexTests.cmake)
