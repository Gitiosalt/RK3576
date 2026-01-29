#ifndef COMMON_H
#define COMMON_H

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <stdint.h>
#include <stdbool.h>
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <fcntl.h>
#include <termios.h>
#include <time.h>
#include "msg_queue.h"
#include "statemachine_thread.h"

// -------------------------- Socket 配置项 --------------------------

// 指令码定义
#define CMD_NETWORK_START       0x01    // 网络启动（PC→MX）
#define CMD_NETWORK_AUTO_RUN    0x02    // 网络自主运行（PC→MX）
#define CMD_MX_MODE             0x03    // MX运行模式（PC→MX）
#define CMD_REPLACE_CHAIN       0x04    // 替换链设置（PC→MX）
#define CMD_SEND_DATA           0x05    // 发送数据（PC→节点）
#define CMD_BIG_NET_SLOT        0x06    // 大网时隙（MX→PC）
#define CMD_SMALL_NET_MSG       0x07    // 小网遥测（MX→PC）
#define CMD_RECV_DATA           0x08    // 接收数据（MX→PC）
#define CMD_CONTROL_NET_IND     0x09    // 控制网络指示（MX/GZ1/GZ2→PC）
#define CMD_CONTROL_COMFIRM     0x0A    // 控制网络确认（PC→MX/GZ1/GZ2）
#define CMD_LOSECONTROL_IND     0x0B    // 失去控制指示（MX/GZ1/GZ2→PC）
#define CMD_LOSECONTROL_CONFIRM 0x0C    // 失去控制确认（PC→MX/GZ1/GZ2）
#define CMD_CANCEL_RANGE        0x0D    // 取消测距（PC→节点）
#define CMD_RESUME_RANGE        0x0E    // 恢复测距（PC→节点）
#define CMD_APPLY_SLOT          0x0F    // 申请时隙（PC→节点）
#define CMD_CANCEL_SLOT         0x10    // 取消时隙（PC→节点）
#define CMD_NODE_JOIN_START     0x11    // 节点入网（PC→节点）
#define CMD_NODE_LEAVE_START    0x12    // 节点退网（PC→节点）
#define CMD_BASE_SET            0x13    // 基座设置（PC→MX）

// 新增指令：PC请求ARM设备ID / ARM应答ID
#define CMD_GET_ID              0x14    // 请求ARM ID（PC→MX）
#define CMD_SEND_ID             0x15    // ARM发送ID（MX→PC）
#define CMD_SET_RUN_MODE        0x16    // 设置运行模式（PC→MX）
#define CMD_AUTO_REPORT_START   0x17    // 启动主动汇报（PC→MX）
#define CMD_AUTO_REPORT_STOP    0x18    // 停止主动汇报（PC→MX）
#define CMD_DATA_FORWARD_TEST   0x19    // 测试PC数据转发（PC→MX）

// 二进制数据结构体定义
// ARM状态汇报结构体
#pragma pack(push, 1) // 确保结构体按1字节对齐
typedef struct {
    uint32_t timestamp;   // 时间戳（秒级）
    uint8_t  run_mode;    // 运行模式：0=控制运行, 1=自主运行
    uint8_t  state;       // 状态机状态：0-5对应各个状态
    uint8_t  reserved[2]; // 预留字段，对齐到8字节
} ArmReport_t;
#pragma pack(pop)

// ARM设备ID（示例，可替换为实际读取的设备ID）
#define ARM_ID                  "ARM_0001"

// ===================== 全局配置 =====================
#define EXIT_SIGNAL SIGINT
#define PAYLOAD_MAX_LEN 1024
#define QUEUE_MAX_SIZE 10
#define TIMER_INTERVAL 10

// ===================== UDP配置 =====================
#define UDP_PORT_CONTROL 8889            // 端口1：PC向ARM总控线程发送控制指令
#define UDP_PORT_SLOT_SYNC 9000          // 端口2：PC广播时隙同步信号
#define UDP_PORT_BUSINESS 9001          // 端口3：ARM与PC之间的双向业务数据传输
#define UDP_BUFFER_SIZE 1500            // UDP接收缓冲区大小

// 数据下发模式
typedef enum {
    SEND_MODE_BROADCAST,  // 广播
    SEND_MODE_UNICAST     // 单播
} SendMode;

// 数据类型
typedef enum {
    DATA_TYPE_TIMING,     // 时序数据
    DATA_TYPE_CONTROL,    // 控制命令
    DATA_TYPE_DISTANCE,   // 测距数据
    DATA_TYPE_COMMON      // 通用数据
} DataType;

// 网络类型
typedef enum {
    NET_TYPE_BIG,       // 大网
    NET_TYPE_SMALL      // 小网
} NetType;

// 时隙类型
typedef enum {
    SLOT_TYPE_TRANSMIT,  // 传输时隙
    SLOT_TYPE_DISTANCE,  // 测距时隙
    SLOT_TYPE_0,         // 0号时隙
    SLOT_TYPE_1          // 1号时隙
} SlotType;

// 缓冲区状态类型
typedef enum {
    BUFFER_EMPTY,        // 空闲
    BUFFER_USED,         // 占用
    BUFFER_OVERFLOW      // 溢出
} BufferStatusType;

// 状态机枚举（更新为业务状态）
typedef enum {
    STATE_IDLE,        // 初始空闲
    STATE1,            // 网络启动状态
    STATE2,            // 自主运行状态
    STATE3,            // MX模式状态
    STATE4,            // 替换链状态
    STATE5             // 基座设置状态
} ProtoState_t;



// -------------------------- 数据帧格式 --------------------------
#pragma pack(push, 1)
typedef struct {
    uint16_t data_len;  // 数据体长度（仅数据体，不含指令码）
    uint8_t  cmd_code;  // 指令码
    uint8_t  data_body[]; // 柔性数组：数据体
} DataFrame;
#pragma pack(pop)

// 全局变量声明
extern volatile sig_atomic_t g_exit_flag;

// 同步对象
extern pthread_mutex_t g_state_machine_mutex; // 状态机保护锁

extern volatile ProtoState_t g_current_state; // 当前状态机状态

extern volatile int g_client_fd; // 保存PC连接的socket描述符
extern struct sockaddr_in g_client_addr; // 保存PC的地址信息（UDP通信用）

#endif // COMMON_H
