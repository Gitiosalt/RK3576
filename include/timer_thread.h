#ifndef __TIMER_THREAD_H__
#define __TIMER_THREAD_H__

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <pthread.h>
#include <string.h>
#include <stdint.h>
#include <time.h>
#include <stdbool.h>
#include "msg_queue.h"

#define TMR_TABLE_MAX_CNT    32      // 定时器表最大容量
#define TMR_TICK_INTERVAL_MS 20      // 定时器线程心跳节拍(单位ms)
// #define MSG_SRC_TIMER_THREAD 4       // 消息来源：定时器线程

// 定时器时长(单位ms)
#define TMR_SYNC_LOST_TIMEOUT_MS  1000 // 失同步定时器超时时间
#define TMR_HEARTBEAT_TIMEOUT_MS   1000 // 心跳定时器超时时间
#define TMR_INIT_TIMEOUT_MS        1000 // 初始化定时器超时时间
#define TMR_BACKOFF_TIMEOUT_MS      1000 // 防碰撞定时器超时时间
#define TMR_ROLE_CHG_TIMEOUT_MS    1000 // 升降级定时器超时时间
#define TMR_LEAVE_NET_TIMEOUT_MS   1000 // 脱网定时器超时时间

#define TMR_HEARTBEAT_TIMEOUT_MAX 3 // 心跳定时器超时次数上限

// 定时器类型枚举
typedef enum {
    TMR_NONE,
    TMR_SYNC_LOST, // 失同步定时器
    TMR_HEARTBEAT, // 心跳定时器
    TMR_INIT, // 初始化定时器
    TMR_BACKOFF, // 防碰撞定时器
    TMR_ROLE_CHG, // 升降级定时器
    TMR_LEAVE_NET // 脱网定时器
} Tmr_Type_E;


// 定时器操作类型
typedef enum {
    TMR_OP_NONE,
    TMR_OP_START, // 启动定时器
    TMR_OP_RESET, // 重置定时器
    TMR_OP_STOP // 停止定时器
} Tmr_OpType_E;

// 定时器控制请求结构体
typedef struct {
    Tmr_OpType_E tmr_op; // 操作类型
    Tmr_Type_E tmr_type; // 定时器类型
    uint32_t obj_id; // 关联对象标识：邻居节点ID/目标节点ID，0表示全局定时器
    uint32_t timeout_ms; // 定时时长，单位：毫秒(ms)
} Tmr_CtrlReq_S;

// 定时器表项结构体
typedef struct {
    bool valid; // 定时器有效标志
    Tmr_Type_E tmr_type; // 定时器类型
    uint32_t obj_id; // 关联对象标识
    uint32_t timeout_ms; // 定时器总时长(ms) - 固定值
    uint32_t remain_ms; // 定时器剩余时长(ms) - 实时更新，核心计时字段
    uint64_t last_tick_ms; // 上一次更新时间戳(ms) - 系统时基，用于计算流逝时间
} Tmr_Item_S;

// 定时器超时事件结构体
typedef struct {
    Tmr_Type_E     tmr_type;      // 超时的定时器类型
    uint32_t      obj_id;        // 关联对象标识：哪个节点的定时器超时
} Msg_TmrTimeout_S;

// 初始化定时器线程
int timer_init(void); 

// 销毁定时器线程
void timer_destroy(void); 

// 定时器统一控制接口
int tmr_ctrl_request(Tmr_CtrlReq_S *req);

// 删除所有定时器接口
int tmr_delete_all(void);


#endif // __TIMER_THREAD_H__