#!/bin/bash

set -e

# 如果没有 build_dbg 目录，则创建
if [ ! -d "build_dbg" ]; then
    mkdir build_dbg
fi

rm -rf build_dbg/*

cd build_dbg && \
    cmake -DCMAKE_BUILD_TYPE=Debug -DSPARK_RPC_ENABLE_ETCD=ON .. && \
    make -j$(nproc)

echo "---------------------------------------"
echo "Build finished! Debug Binaries are in build_dbg/"
