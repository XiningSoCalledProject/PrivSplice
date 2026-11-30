# Snoopy (github.com/ucbrise/snoopy, SOSP'21) for the YCSB comparison, built on
# Ubuntu 20.04 (the OS its 2021 toolchain targets) with Open Enclave in
# SIMULATION mode (EC2 has no SGX).  Build context: the DeFlex/ycsb directory.
#   docker build -f baselines/snoopy/Dockerfile -t snoopy-ycsb .        (see docker_build.sh)
FROM ubuntu:20.04
ARG OE_VERSION=0.17.7
ARG SNOOPY_COMMIT=da4c98e3876c10cf52aa51ece3b62c5e8b8e335a
ARG JOBS=16
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates wget gnupg git build-essential cmake autoconf automake libtool pkg-config \
      zlib1g-dev libssl-dev libboost-dev clang-11 python3 procps iproute2 \
 && rm -rf /var/lib/apt/lists/*

# Open Enclave SDK (+ the Intel SGX runtime packages it depends on)
RUN echo 'deb [arch=amd64] https://download.01.org/intel-sgx/sgx_repo/ubuntu focal main' > /etc/apt/sources.list.d/intel-sgx.list \
 && wget -qO - https://download.01.org/intel-sgx/sgx_repo/ubuntu/intel-sgx-deb.key | apt-key add - \
 && echo 'deb [arch=amd64] https://packages.microsoft.com/ubuntu/20.04/prod focal main' > /etc/apt/sources.list.d/msprod.list \
 && wget -qO - https://packages.microsoft.com/keys/microsoft.asc | apt-key add - \
 && apt-get update \
 && (apt-get install -y libsgx-enclave-common libsgx-dcap-ql libsgx-dcap-ql-dev || true) \
 && if [ -n "$OE_VERSION" ]; then apt-get install -y "open-enclave=$OE_VERSION"; else apt-get install -y open-enclave; fi \
 && rm -rf /var/lib/apt/lists/*

# Snoopy at the pinned commit, with its pinned protobuf / gRPC submodules
RUN git clone https://github.com/ucbrise/snoopy.git /snoopy && cd /snoopy && git checkout -q "$SNOOPY_COMMIT" \
 && git submodule update --init third_party/protobuf third_party/grpc \
 && cd third_party/grpc && git submodule update --init --recursive
RUN cd /snoopy/third_party/protobuf/cmake && mkdir -p build && cd build \
 && cmake -Dprotobuf_BUILD_TESTS=OFF -DCMAKE_BUILD_TYPE=Release -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
          -DCMAKE_INSTALL_PREFIX=/snoopy/third_party/protobuf/install .. \
 && make -j"$JOBS" && make install
RUN cd /snoopy/third_party/grpc && mkdir -p build && cd build \
 && cmake -DCMAKE_PREFIX_PATH=/snoopy/third_party/protobuf/install -DgRPC_INSTALL=ON -DgRPC_BUILD_TESTS=OFF \
          -DgRPC_PROTOBUF_PROVIDER=package -DgRPC_ZLIB_PROVIDER=package -DgRPC_CARES_PROVIDER=module \
          -DgRPC_SSL_PROVIDER=package -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=/snoopy/third_party/grpc/build/install .. \
 && make -j"$JOBS" && make install

# Snoopy bundles GCC 7's x86 intrinsic headers (include/intrinsics/*.h) and its README builds on
# Ubuntu 18.04 with the default compiler, i.e. GCC 7.  clang (any version) and newer GCCs reject
# those headers (unknown/changed __builtin_ia32_* builtins), so build Snoopy with gcc-7 / g++-7.
# (Separate layer after protobuf/gRPC so those cached layers are reused.)
RUN apt-get update && apt-get install -y --no-install-recommends gcc-7 g++-7 \
 && rm -rf /var/lib/apt/lists/*

# our patch (OE_SIMULATION flag + ycsb_client target) and the replay client
COPY baselines/snoopy/snoopy_ycsb.patch baselines/snoopy/ycsb_client.cpp YcsbGen.h /tmp/ycsb/
RUN cd /snoopy && git apply /tmp/ycsb/snoopy_ycsb.patch \
 && cp /tmp/ycsb/ycsb_client.cpp /tmp/ycsb/YcsbGen.h client/
ARG SNOOPY_CC=gcc-7
ARG SNOOPY_CXX=g++-7
RUN cd /snoopy && mkdir -p build && cd build \
 && . /opt/openenclave/share/openenclave/openenclaverc \
 && export OE_SIMULATION=1 CC=$SNOOPY_CC CXX=$SNOOPY_CXX \
 && cmake -DCMAKE_BUILD_TYPE=Release .. \
 && make -j"$JOBS" suboram_host suboram_sign_enc load_balancer_host load_balancer_sign_enc ycsb_client \
 && ls -la suboram/host/suboram_host suboram/enc/suboram_enc.signed load_balancer/host/load_balancer_host \
           load_balancer/enc/load_balancer_enc.signed client/ycsb_client
ENV OE_SIMULATION=1
WORKDIR /deflex
