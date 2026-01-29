#ifndef MSG_QUEUE_H
#define MSG_QUEUE_H

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <pthread.h>
#include <string.h>
#include <stdint.h>

// 消息队列的全局配置宏
#define MSG_MAX_LEN        128    // 单条消息的最大载荷长度
#define MSG_QUEUE_MAX_SIZE 64     // 消息队列的最大容量
#define TRUE               1
#define FALSE              0

// 统一的消息类型枚举
typedef enum {
    //时隙中断线程
    Msg_TsIrp, // 时隙中断消息

    //数据读取与解析线程
    Msg_RngRst, //测距结果消息
    Msg_TsSeqNum, // 时隙编号消息
    Msg_Ts0, // 时隙0同步消息
    Msg_Ts1, // 时隙1同步消息
    Msg_RoleChg, // 升降级消息
    Msg_AutoMode, // 自主工作模式消息
    Msg_SlotChg, // 申请释放时隙消息
    Msg_SlotChgfail, // 时隙更新失败消息
    Msg_NeighborTbl, // 邻居表消息
    Msg_Position, // 位置消息
    Msg_Join, // 入网申请消息
    Msg_JoinResult, // 入网申请结果消息
    Msg_LeaveNet, // 脱网消息
    Msg_RoleChgFwd, // 升降级转发消息
    Msg_RoleChgAck, // 升降级确认消息
    Msg_RecvFalse, // 接收错误消息

    //数据命令下发线程
    Cmd_Rng, // 测距命令
    Cmd_SendData, // 发送数据命令

    //总控线程
    Msg_StateRpt, // 状态反馈消息
    Msg_Alarm, // 警报消息
    Msg_CfgResult, // 配置结果消息
    Msg_DataRpt, // 数据上报消息
    Cmd_RoleChg, // 升降级命令
    Cmd_SlotChg, // 申请释放时隙命令
    Cmd_RebuildNet, // 网络重构命令
    Cmd_SetParam, // 设置参数命令

    //定时器线程
    Msg_TmrTimeout, // 定时器超时消息

    //通用消息
    Msg_Other, // 通用消息

} Msg_Type_E;

// 消息来源枚举
typedef enum {
    MSG_SRC_NONE = 0,
    TIMER_THREAD, // 来源：定时器线程
    DATA_RECV_THREAD, // 来源：数据读取与解析线程
    DATA_SEND_THREAD, // 来源：数据命令下发线程
    STATE_MACHINE_THREAD, // 来源：状态机线程
    INTERRUPT_THREAD, // 来源：中断线程
    MASTER_CTRL_THREAD, // 来源：总控线程
} Msg_Src_E;

// 消息结构体
typedef struct {
    Msg_Src_E msg_src;          // 消息来源
    Msg_Src_E msg_dst;          // 消息目标
    Msg_Type_E msg_type;         // 消息类型    
    uint16_t data_len;         // 载荷长度
    uint8_t data_buf[MSG_MAX_LEN]; // 消息载荷
} NetMsg_S;

// 消息队列初始化函数
void msg_queue_init(void);

// 消息入队函数
int msg_queue_push(NetMsg_S *p_msg);

// 消息出队函数
int msg_queue_pop(NetMsg_S *p_msg, Msg_Src_E dst);

// 设置消息队列退出标志
void msg_queue_set_exit(void);

// 消息队列销毁函数
void msg_queue_destroy(void);

#endif // MSG_QUEUE_H