# ARM Controller 项目文档

## 项目概述

ARM Controller 是一个基于RK3576 ARM开发板的网络控制器项目，实现了多线程并发处理、UDP网络通信、状态机管理和时隙同步等功能。项目采用应用层消息队列实现线程间通信，使用3个独立UDP端口实现不同类型数据的物理隔离。

## 项目结构

```
arm_controller/
├── include/                 # 头文件目录
│   ├── common.h             # 公共定义和全局变量
│   ├── thread_interface.h   # 线程接口声明
│   ├── msg_queue.h          # 应用层消息队列接口
│   ├── statemachine_thread.h # 状态机线程接口
│   ├── timer_thread.h       # 定时器线程接口
│   └── XY_network.h         # 网络相关定义
├── src/                    # 源代码目录
│   ├── main.c               # 主程序入口
│   ├── utils.c              # 工具函数
│   ├── msg_queue.c          # 应用层消息队列实现
│   ├── controller_thread.c   # 总控线程（端口8889）
│   ├── interrupt_thread.c    # 时隙中断线程（端口9000）
│   ├── data_receive_thread.c # 数据接收线程（端口9001）
│   ├── data_send_thread.c   # 数据下发线程
│   ├── statemachine_thread.c # 状态机线程
│   ├── statemachine_app.c   # 状态机应用函数
│   └── timer_thread.c       # 定时器线程
├── PC/                     # PC端程序
│   ├── udp_send/            # UDP广播测试程序
│   │   └── udp_send.cpp    # 时隙号广播和业务数据发送
│   └── Simulated-PC/        # 模拟PC程序
│       └── Simulated-PC.cpp # PC控制端程序
├── udp_send.cpp             # PC端UDP广播程序（独立）
├── upper_file_send.cpp      # PC端控制程序（独立）
├── CMakeLists.txt           # CMake构建配置
└── README.md               # 本文档
```

## 系统架构

### 线程架构

项目采用多线程并发架构，包含以下线程：

| 线程名称 | 功能描述 | 监听端口 | 通信方式 |
|---------|---------|----------|---------|
| **总控线程** | 接收PC控制指令，管理系统状态 | 8889 | UDP单播 |
| **时隙中断线程** | 接收PC时隙广播，触发数据接收 | 9000 | UDP广播 |
| **数据接收线程** | 接收PC业务数据，解析并转发 | 9001 | UDP单播 |
| **数据下发线程** | 向PC发送响应数据 | - | 消息队列 |
| **状态机线程** | 管理系统状态转换 | - | 消息队列 |
| **定时器线程** | 定时任务和超时处理 | - | 消息队列 |

### 消息队列架构

项目使用统一的应用层消息队列实现线程间通信：

**消息结构体（NetMsg_S）**：
```c
typedef struct {
    Msg_Src_E msg_src;          // 消息来源
    Msg_Src_E msg_dst;          // 消息目标
    Msg_Type_E msg_type;        // 消息类型
    uint16_t data_len;          // 载荷长度
    uint8_t data_buf[MSG_MAX_LEN]; // 消息载荷
} NetMsg_S;
```

**消息路由机制**：
- 通过`msg_dst`字段将消息路由到目标线程
- 每个线程从消息队列中过滤属于自己的消息
- 实现线程间解耦，提供统一的通信接口

**主要消息流向**：
1. `interrupt_thread → data_receive_thread`：时隙号消息（Msg_TsIrp）
2. `data_receive_thread → state_machine_thread`：业务数据消息
3. `state_machine_thread → data_send_thread`：下发数据消息
4. `timer_thread → state_machine_thread`：定时器超时消息（Msg_TmrTimeout）
5. `controller_thread → state_machine_thread`：控制指令消息

### UDP通信架构

项目使用3个独立UDP端口实现不同类型数据的物理隔离：

#### 端口1：控制指令端口（8889）
- **功能**：PC向ARM发送控制指令
- **通信方式**：UDP单播
- **数据格式**：数据帧（数据长度、指令码、数据体）
- **主要指令**：
  - 网络启动/自主运行
  - 设置运行模式
  - 节点入网/退网
  - 申请/取消时隙
  - 获取设备ID

#### 端口2：时隙同步端口（9000）
- **功能**：PC广播时隙同步信号
- **通信方式**：UDP广播
- **广播地址**：192.168.1.255
- **数据格式**：通用数据帧（功能码0x01、时隙号）
- **工作流程**：
  1. PC广播时隙号（0-79）
  2. ARM接收广播并解析时隙号
  3. ARM向PC发送时隙响应
  4. ARM通过消息队列唤醒数据接收线程

#### 端口3：业务数据端口（9001）
- **功能**：ARM与PC之间的双向业务数据传输
- **通信方式**：UDP单播
- **数据格式**：98字节业务数据
- **工作流程**：
  1. 时隙中断线程唤醒数据接收线程
  2. 数据接收线程从端口3接收业务数据
  3. 解析98字节数据并提取消息
  4. 将消息转发到状态机线程
  5. 数据下发线程向PC发送响应

## 状态机设计

### 状态定义

```c
typedef enum {
    STATE_IDLE,        // 初始空闲
    STATE1,           // 网络启动状态
    STATE2,           // 自主运行状态
    STATE3,           // MX模式状态
    STATE4,           // 替换链状态
    STATE5            // 基座设置状态
} ProtoState_t;
```

### 状态机应用函数

**statemachine_app.c** 提供以下核心功能：

| 函数名 | 功能描述 |
|-------|---------|
| `msg_ts_parsing()` | 解析时隙0/1消息，生成时隙分配表 |
| `is_send_ts()` | 判断下一时隙是否为发送时隙 |
| `is_ts_allocated()` | 判断本节点是否被分配时隙 |
| `upd_neighbor_tbl()` | 更新邻居表，处理心跳和超时 |
| `timeout_handle()` | 处理各种定时器超时事件 |

## 编译和部署

### 交叉编译环境

**编译工具链**：aarch64-buildroot-linux-gnu-gcc
**目标平台**：RK3576 ARM开发板
**C标准**：C99

### 编译步骤

#### 1. 加载交叉编译环境变量
```bash
source /home/tronlong/RK3576/rk3576_linux6.1_release/buildroot/output/rockchip_rk3576/host/environment-setup
```

#### 2. 创建并进入构建目录
```bash
mkdir -p build
cd build
```

#### 3. 使用CMake生成Makefile
```bash
cmake ..
```

#### 4. 编译生成可执行文件
```bash
make
```

#### 5. 检查生成的可执行文件
```bash
file arm_controller
```

### 部署到ARM开发板

#### 1. 传输可执行文件到开发板
```bash
scp ./arm_controller root@192.168.1.2:/root/demo
```

#### 2. 在开发板上运行程序
```bash
ssh root@192.168.1.2
cd /root/demo
./arm_controller
```

## PC端程序

### UDP广播程序（udp_send.cpp）

**功能**：
- 广播时隙号到所有ARM设备（端口9000）
- 发送98字节业务数据到ARM设备（端口9001）
- 接收ARM设备的时隙响应

**编译**：
```bash
g++ udp_send.cpp -o udp_send -lws2_32
```

**运行**：
```bash
./udp_send
```

### 控制程序（upper_file_send.cpp）

**功能**：
- 向ARM发送控制指令（端口8889）
- 接收ARM的响应数据
- 支持多种控制指令

**编译**：
```bash
g++ upper_file_send.cpp -o upper_file_send -lws2_32
```

**运行**：
```bash
./upper_file_send
```

## 指令码定义

| 指令码 | 指令名称 | 方向 | 功能描述 |
|-------|---------|------|---------|
| 0x01 | CMD_NETWORK_START | PC→MX | 网络启动 |
| 0x02 | CMD_NETWORK_AUTO_RUN | PC→MX | 网络自主运行 |
| 0x03 | CMD_MX_MODE | PC→MX | MX运行模式 |
| 0x04 | CMD_REPLACE_CHAIN | PC→MX | 替换链设置 |
| 0x05 | CMD_SEND_DATA | PC→节点 | 发送数据 |
| 0x06 | CMD_BIG_NET_SLOT | MX→PC | 大网时隙 |
| 0x07 | CMD_SMALL_NET_MSG | MX→PC | 小网遥测 |
| 0x08 | CMD_RECV_DATA | MX→PC | 接收数据 |
| 0x09 | CMD_CONTROL_NET_IND | MX/GZ1/GZ2→PC | 控制网络指示 |
| 0x0A | CMD_CONTROL_COMFIRM | PC→MX/GZ1/GZ2 | 控制网络确认 |
| 0x0B | CMD_LOSECONTROL_IND | MX/GZ1/GZ2→PC | 失去控制指示 |
| 0x0C | CMD_LOSECONTROL_CONFIRM | PC→MX/GZ1/GZ2 | 失去控制确认 |
| 0x0D | CMD_CANCEL_RANGE | PC→节点 | 取消测距 |
| 0x0E | CMD_RESUME_RANGE | PC→节点 | 恢复测距 |
| 0x0F | CMD_APPLY_SLOT | PC→节点 | 申请时隙 |
| 0x10 | CMD_CANCEL_SLOT | PC→节点 | 取消时隙 |
| 0x11 | CMD_NODE_JOIN_START | PC→节点 | 节点入网 |
| 0x12 | CMD_NODE_LEAVE_START | PC→节点 | 节点退网 |
| 0x13 | CMD_BASE_SET | PC→MX | 基座设置 |
| 0x14 | CMD_GET_ID | PC→MX | 请求ARM ID |
| 0x15 | CMD_SEND_ID | MX→PC | ARM发送ID |
| 0x16 | CMD_SET_RUN_MODE | PC→MX | 设置运行模式 |
| 0x17 | CMD_AUTO_REPORT_START | PC→MX | 启动主动汇报 |
| 0x18 | CMD_AUTO_REPORT_STOP | PC→MX | 停止主动汇报 |
| 0x19 | CMD_DATA_FORWARD_TEST | PC→MX | 测试PC数据转发 |

## 系统启动流程

1. **初始化应用层消息队列**
2. **启动状态机线程**
3. **启动定时器线程**
4. **创建总控线程**（监听端口8889）
5. **创建时隙中断线程**（监听端口9000）
6. **创建数据接收线程**（监听端口9001）
7. **创建数据下发线程**
8. **主线程等待退出信号**

## 退出机制

### 正常退出流程

1. 用户按下Ctrl+C
2. 信号处理函数设置`g_exit_flag = 1`
3. 各个线程检测到退出标志后退出
4. 主线程调用`msg_queue_set_exit()`唤醒所有等待的线程
5. 主线程等待2秒让所有线程退出
6. 主线程清理所有资源：
   - 销毁状态机
   - 销毁定时器
   - 销毁消息队列
   - 销毁互斥锁
7. 程序正常退出

### 信号处理机制

- 使用`sigaction()`函数注册信号处理函数
- 使用`SA_RESETHAND`标志防止信号重复触发
- 信号处理函数只设置退出标志，不进行复杂操作
- 资源清理在主线程中进行

## 常见问题

### 1. CMake找不到交叉编译器
确保已正确加载环境变量，并且环境变量`CC`已设置为`aarch64-buildroot-linux-gnu-gcc`。

### 2. 链接错误
确保已正确链接pthread库。CMakeLists.txt中已经添加了`target_link_libraries(socket pthread)`。

### 3. 编译成功但运行失败
- 检查可执行文件是否为aarch64架构：`file arm_controller`
- 确保开发板上的库版本与编译环境兼容
- 检查程序依赖：`aarch64-buildroot-linux-gnu-readelf -d arm_controller`

### 4. UDP通信失败
- 检查网络连接是否正常
- 确认PC和ARM在同一网段（192.168.1.x）
- 检查防火墙设置
- 确认端口未被占用

### 5. 数据接收不一致
- 检查时序是否匹配
- 增加接收重试次数
- 调整发送和接收的延迟时间
- 检查网络延迟和丢包情况

## 版本信息

- **版本**：5.0.0
- **支持平台**：RK3576 ARM开发板
- **编译工具链**：aarch64-buildroot-linux-gnu-gcc
- **C标准**：C99
- **消息队列**：应用层消息队列
- **通信协议**：UDP

## 更新历史

### v5.0.0（当前版本）
- **应用层消息队列架构**：从System V消息队列迁移到应用层消息队列
  - 使用统一的应用层消息队列（msg_queue.c）实现所有线程间通信
  - 消息结构体使用NetMsg_S，包含msg_src和msg_dst字段用于消息路由
  - 所有线程通过msg_queue_push()和msg_queue_pop()进行通信
  - 更适合单进程多线程架构，性能更好
- **信号处理优化**：使用sigaction()替代signal()，防止信号重复触发
- **非阻塞Socket**：将所有UDP socket设置为非阻塞模式，避免阻塞导致无法退出
- **数据接收重试机制**：在数据接收线程中添加重试机制，处理时序问题
- **完整数据打印**：在PC发送和ARM接收时打印完整的98字节数据，便于调试
- **代码清理**：删除废弃的同步对象、全局变量和函数
- **三端口通信**：实现3个独立UDP端口，实现不同类型数据的物理隔离
- **线程通信优化**：所有线程间通信通过统一的应用层消息队列实现，实现解耦

### v4.0.0
- **代码清理**：删除废弃的同步对象、全局变量和函数
- **架构重构**：删除fpga.c文件，移除fpga进程相关逻辑
- **三端口通信**：实现3个独立UDP端口，实现不同类型数据的物理隔离
- **数据优化**：时隙号使用1字节（uint8_t）替代2字节，减少数据传输长度

## 技术特点

1. **多线程并发**：采用多线程架构，提高系统并发处理能力
2. **应用层消息队列**：使用统一的消息队列实现线程间通信，实现解耦
3. **消息路由机制**：通过msg_dst字段实现消息路由到目标线程
4. **三端口隔离**：使用3个独立UDP端口实现不同类型数据的物理隔离
5. **非阻塞Socket**：使用非阻塞Socket，避免阻塞导致无法退出
6. **信号处理优化**：使用sigaction()和SA_RESETHAND标志，防止信号重复触发
7. **状态机管理**：实现完整的状态机管理，支持多种状态转换
8. **时隙同步**：实现时隙同步机制，支持多节点协同工作
9. **邻居表管理**：实现邻居表管理，支持节点发现和维护
10. **定时器管理**：实现定时器管理，支持多种定时任务

## 联系方式

如有问题或建议，请联系项目维护者。

## 许可证

本项目仅供学习和研究使用。
