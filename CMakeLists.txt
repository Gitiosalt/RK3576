cmake_minimum_required(VERSION 3.10)

# 项目名称
project(arm_controller VERSION 1.0.0 LANGUAGES C)

# 交叉编译配置
if(DEFINED ENV{ARCH} AND ENV{ARCH} STREQUAL "aarch64")
    set(CMAKE_SYSTEM_NAME Linux)
    set(CMAKE_SYSTEM_PROCESSOR aarch64)
    
    # 使用环境变量中的交叉编译器
    set(CMAKE_C_COMPILER $ENV{CC})
    set(CMAKE_CXX_COMPILER $ENV{CXX})
    
    # 设置编译和链接标志
    set(CMAKE_C_FLAGS "$ENV{CFLAGS} -g")
    set(CMAKE_EXE_LINKER_FLAGS "$ENV{LDFLAGS}")
endif()

# 设置C标准
set(CMAKE_C_STANDARD 99)
set(CMAKE_C_STANDARD_REQUIRED ON)

# 包含目录
include_directories(include)

# 源文件
set(SOURCES
    src/main.c
    src/utils.c
    src/msg_queue.c
    src/controller_thread.c
    src/interrupt_thread.c
    src/statemachine_thread.c
    src/data_receive_thread.c
    src/data_send_thread.c
    src/timer_thread.c
    src/statemachine_app.c
)

# 生成可执行文件
add_executable(arm_controller ${SOURCES})

# 链接线程库
target_link_libraries(arm_controller pthread)

# 编译选项
target_compile_options(arm_controller PRIVATE -Wall -Wextra)
