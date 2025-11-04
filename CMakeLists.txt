cmake_minimum_required(VERSION 3.16)
project(rabbitMQ-server CXX)

# Ensure C++17 for <filesystem> and modern language features
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Paths for rabbitmq-c and (optional) OpenSSL on this machine
set(CMAKE_PREFIX_PATH "C:/Users/Dennis/Apps/externlibs/zebu")
set(OPENSSL_ROOT_DIR "C:/Users/Dennis/Apps/externlibs/zebu/OpenSSL")
find_package(rabbitmq-c REQUIRED)

add_executable(rabbitMQ-server main.cpp)

# Add nlohmann_json include paths (header-only). Try common layouts.
target_include_directories(rabbitMQ-server PRIVATE
	"C:/Users/Dennis/Apps/covise/src/3rdparty/nlohmann_json/include"
	"C:/Users/Dennis/Apps/covise/src/3rdparty/nlohmann_json/single_include"
	"C:/Users/Dennis/Apps/covise/src/3rdparty/nlohmann_json"
)

target_link_libraries(rabbitMQ-server PRIVATE rabbitmq::rabbitmq)