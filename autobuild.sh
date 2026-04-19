#!/bin/bash

set -e

# 如果没有 build 目录，则创建
if [ ! -d "build" ]; then
    mkdir build
fi

rm -rf build/*

cd build && \
    cmake -DSPARK_RPC_ENABLE_ETCD=ON .. && \
    make -j$(nproc)

echo "---------------------------------------"
echo "Build finished! Binaries are in build/"
