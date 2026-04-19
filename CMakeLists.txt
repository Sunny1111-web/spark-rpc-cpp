cmake_minimum_required(VERSION 3.14)
project(spark_rpc LANGUAGES CXX)

option(SPARK_RPC_ENABLE_BENCH "Build spark-rpc benchmark tool" ON)
option(SPARK_RPC_USE_BUNDLED_MUDUO "Build bundled muduo when system muduo is unavailable" OFF)
option(SPARK_RPC_ENABLE_ETCD "Enable HTTP-based Etcd service discovery" OFF)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

set(SPARK_RPC_MUDUO_DIR ${CMAKE_CURRENT_SOURCE_DIR}/../muduo CACHE PATH "Path to muduo source tree")
set(SPARK_RPC_PROTO_DIR ${CMAKE_CURRENT_SOURCE_DIR}/../proto CACHE PATH "Path to spark-push proto sources")

find_package(Protobuf REQUIRED)
find_package(OpenSSL REQUIRED)
find_package(ZLIB REQUIRED)
# Ubuntu/Debian 的 libzstd-dev cmake config 使用小写包名 'zstd'，而非 'ZSTD'
# 采用多级探测：config 模式（小写）→ config 模式（大写）→ find_library 兜底
find_package(zstd CONFIG QUIET)
if(zstd_FOUND)
    set(ZSTD_FOUND TRUE)
    message(STATUS "spark-rpc: found Zstd via config (zstd) version=${zstd_VERSION}")
    if(NOT TARGET ZSTD::ZSTD)
        if(TARGET zstd::libzstd_shared)
            add_library(ZSTD::ZSTD ALIAS zstd::libzstd_shared)
        elseif(TARGET zstd::libzstd_static)
            add_library(ZSTD::ZSTD ALIAS zstd::libzstd_static)
        endif()
    endif()
else()
    find_package(ZSTD CONFIG QUIET)
    if(ZSTD_FOUND)
        message(STATUS "spark-rpc: found Zstd via config (ZSTD)")
    else()
        # 最终兜底：直接查找头文件和库文件（含 Ubuntu 多架构路径）
        find_library(ZSTD_LIBRARY NAMES zstd
            PATHS /usr/lib /usr/local/lib /usr/lib/x86_64-linux-gnu NO_DEFAULT_PATH)
        find_path(ZSTD_INCLUDE_DIR NAMES zstd.h
            PATHS /usr/include /usr/local/include NO_DEFAULT_PATH)
        if(ZSTD_LIBRARY AND ZSTD_INCLUDE_DIR)
            set(ZSTD_FOUND TRUE)
            message(STATUS "spark-rpc: found Zstd via find_library: ${ZSTD_LIBRARY}")
            if(NOT TARGET ZSTD::ZSTD)
                add_library(ZSTD::ZSTD UNKNOWN IMPORTED)
                set_target_properties(ZSTD::ZSTD PROPERTIES
                    IMPORTED_LOCATION "${ZSTD_LIBRARY}"
                    INTERFACE_INCLUDE_DIRECTORIES "${ZSTD_INCLUDE_DIR}")
            endif()
        else()
            message(STATUS "spark-rpc: Zstd NOT found (lib=${ZSTD_LIBRARY} inc=${ZSTD_INCLUDE_DIR})")
        endif()
    endif()
endif()

# 优先查找系统 muduo，若未找到可切换为捆绑源码
find_path(MUDUO_INCLUDE_DIR muduo/net/TcpServer.h
    PATHS /usr/include /usr/local/include ${SPARK_RPC_MUDUO_DIR})
find_library(MUDUO_BASE_LIBRARY NAMES muduo_base PATHS /usr/lib /usr/local/lib)
find_library(MUDUO_NET_LIBRARY NAMES muduo_net PATHS /usr/lib /usr/local/lib)

if(MUDUO_BASE_LIBRARY AND MUDUO_NET_LIBRARY AND MUDUO_INCLUDE_DIR)
    message(STATUS "spark-rpc: using system muduo (include: ${MUDUO_INCLUDE_DIR})")
else()
    if(SPARK_RPC_USE_BUNDLED_MUDUO)
        if(EXISTS ${SPARK_RPC_MUDUO_DIR}/base/CMakeLists.txt AND EXISTS ${SPARK_RPC_MUDUO_DIR}/net/CMakeLists.txt)
            message(STATUS "spark-rpc: using bundled muduo from ${SPARK_RPC_MUDUO_DIR}")
            add_subdirectory(${SPARK_RPC_MUDUO_DIR}/base ${CMAKE_BINARY_DIR}/muduo/base)
            add_subdirectory(${SPARK_RPC_MUDUO_DIR}/net ${CMAKE_BINARY_DIR}/muduo/net)
            set(MUDUO_BASE_LIBRARY muduo_base)
            set(MUDUO_NET_LIBRARY muduo_net)
            set(MUDUO_INCLUDE_DIR ${SPARK_RPC_MUDUO_DIR})
        else()
            message(FATAL_ERROR "muduo not found. Install system muduo or provide bundled sources at ${SPARK_RPC_MUDUO_DIR}.")
        endif()
    else()
        message(FATAL_ERROR "muduo not found. Please install muduo (muduo_base/muduo_net) or set SPARK_RPC_USE_BUNDLED_MUDUO=ON.")
    endif()
endif()

if(SPARK_RPC_ENABLE_BENCH AND NOT TARGET spark_push_proto)
    # 生成 bench 所需的 proto 代码
    file(GLOB PROTO_FILES "${CMAKE_CURRENT_SOURCE_DIR}/proto/*.proto")
    if(PROTO_FILES)
        message(STATUS "spark-rpc: generating proto from ${PROTO_FILES}")
        protobuf_generate_cpp(SPARK_RPC_PROTO_SRCS SPARK_RPC_PROTO_HDRS ${PROTO_FILES})
        add_library(spark_push_proto ${SPARK_RPC_PROTO_SRCS} ${SPARK_RPC_PROTO_HDRS})
        target_include_directories(spark_push_proto PUBLIC ${CMAKE_CURRENT_BINARY_DIR})
        target_link_libraries(spark_push_proto PUBLIC protobuf::libprotobuf)
    else()
        message(FATAL_ERROR "spark_push_proto targets not found. Provide .proto files in proto/ directory.")
    endif()
endif()

include_directories(${CMAKE_CURRENT_SOURCE_DIR}/include)

set(SPARK_RPC_SOURCES
    src/thread_pool.cpp
    src/protocol.cpp
    src/serialization.cpp
    src/compression.cpp
    src/crypto.cpp
    src/codec.cpp
    src/rpc_server.cpp
    src/rpc_client.cpp
    src/registry.cpp
    src/etcd_registry.cpp
    src/load_balancer.cpp
    src/rpc_channel.cpp
    src/rpc_controller.cpp
)

add_library(spark_rpc ${SPARK_RPC_SOURCES})

target_include_directories(spark_rpc
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/include
        ${MUDUO_INCLUDE_DIR}
)

target_link_libraries(spark_rpc
    PUBLIC
        ${MUDUO_NET_LIBRARY}
        ${MUDUO_BASE_LIBRARY}
        protobuf::libprotobuf
        OpenSSL::Crypto
        ZLIB::ZLIB
)

if(ZSTD_FOUND)
    target_link_libraries(spark_rpc PUBLIC ZSTD::ZSTD)
    target_compile_definitions(spark_rpc PUBLIC SPARK_RPC_HAS_ZSTD=1)
else()
    target_compile_definitions(spark_rpc PUBLIC SPARK_RPC_HAS_ZSTD=0)
endif()

if(SPARK_RPC_ENABLE_ETCD)
    target_compile_definitions(spark_rpc PUBLIC SPARK_RPC_ENABLE_ETCD=1)
    if(SPARK_RPC_ENABLE_BENCH)
        # 单文件简易联调样例
        add_executable(spark_rpc_bench_etcd_example bench/bench_etcd_example.cpp)
        target_link_libraries(spark_rpc_bench_etcd_example PRIVATE spark_rpc spark_push_proto muduo_net muduo_base)
        
        # 将分离的模拟测试程序加入构建
        add_executable(spark_rpc_bench_etcd_server bench/bench_etcd_server.cpp)
        target_link_libraries(spark_rpc_bench_etcd_server PRIVATE spark_rpc spark_push_proto muduo_net muduo_base)
        
        add_executable(spark_rpc_bench_etcd_client bench/bench_etcd_client.cpp)
        target_link_libraries(spark_rpc_bench_etcd_client PRIVATE spark_rpc spark_push_proto muduo_net muduo_base)
        
        add_executable(spark_rpc_bench_etcd_multi bench/bench_etcd_multi.cpp)
        target_link_libraries(spark_rpc_bench_etcd_multi PRIVATE spark_rpc spark_push_proto muduo_net muduo_base)
    endif()
endif()

target_compile_features(spark_rpc PUBLIC cxx_std_17)

if(SPARK_RPC_ENABLE_BENCH)
    add_executable(spark_rpc_bench bench/bench_main.cpp)
    target_link_libraries(spark_rpc_bench PRIVATE spark_rpc spark_push_proto muduo_net muduo_base)
    add_executable(spark_rpc_bench_server bench/bench_server.cpp)
    target_link_libraries(spark_rpc_bench_server PRIVATE spark_rpc spark_push_proto muduo_net muduo_base)
    add_executable(spark_rpc_bench_multi bench/bench_multi.cpp)
    target_link_libraries(spark_rpc_bench_multi PRIVATE spark_rpc spark_push_proto muduo_net muduo_base)
    add_executable(spark_rpc_bench_async bench/bench_async.cpp)
    target_link_libraries(spark_rpc_bench_async PRIVATE spark_rpc spark_push_proto muduo_net muduo_base)
    # 文档中的示例程序，便于快速验证
    add_executable(spark_rpc_bench_example_client bench/bench_example_client.cpp)
    target_link_libraries(spark_rpc_bench_example_client PRIVATE spark_rpc spark_push_proto muduo_net muduo_base)
    add_executable(spark_rpc_bench_example_cluster bench/bench_example_cluster.cpp)
    target_link_libraries(spark_rpc_bench_example_cluster PRIVATE spark_rpc spark_push_proto muduo_net muduo_base)

    add_executable(channel_example bench/example.cpp)
    target_link_libraries(channel_example PRIVATE spark_rpc spark_push_proto muduo_net muduo_base)
endif()