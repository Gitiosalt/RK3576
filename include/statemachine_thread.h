#ifndef __STATEMACHINE_THREAD_H__
#define __STATEMACHINE_THREAD_H__

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <pthread.h>
#include <string.h>
#include <stdint.h>
#include "msg_queue.h"
#include "timer_thread.h"
// #include "XY_network.h"

#define LOCAL_NODE_ID 2 // 本地节点id
#define MAX_NODE_CNT 64 // 最大节点数
#define NODE_STATE_MAX_CNT 7 // 状态总数，查表边界校验用
#define MSG_TYPE_MAX_CNT 28 // 消息类型总数，查表边界校验用
#define TIME_SLOT_TAB_CNT 90
#define MAX_DATA_SIZE 128

// 节点状态枚举
typedef enum {
    NODE_ON, // 节点上电
    SYN_FALSE, // 未同步
    SYN_TRUE_CON_FALSE, // 已同步，未连接
    SYN_TRUE_CON_TRUE, // 已同步，已连接
    SYN_TRUE_NEW_NODE, // 已同步，新节点
    SYN_TRUE_CONNECTING, // 已同步，入网中
    SYN_TRUE_IDEN_CHANGING // 已同步，升降级
} Node_State_E;

//节点身份枚举
typedef enum {
    MX,
    GZ,
    BY,
    ZJ,
    BACKUP_ZJ,
    DJ,
    NEWNODE
} Identity_E;

// 单时隙分配结构
typedef struct {
    uint8_t timeslot_num; // 时隙编号
    uint8_t sender_node_id; // 发送节点ID
    uint8_t receiver_node_id; // 接收节点ID
    uint8_t timeslot_func; // 时隙功能标识
    uint8_t trans_content; // 传输内容标识
    uint8_t is_allocated; // 时隙是否已分配
} TimeSlot_S;

// 时隙分配表
typedef struct {
    uint8_t frame_num; // 帧号
    uint8_t network_type; // 网络类型 0:大网 1:小网1 2:小网2
    TimeSlot_S timeslot_allocation[TIME_SLOT_TAB_CNT]; // 时隙分配数组
} TimeSlot_Tab_S;

// 邻居节点
typedef struct {
    uint8_t node_id; // 节点ID
    uint8_t time_out_cnt; // 超时次数
    uint8_t is_connected; // 节点是否入网
} Neighbor_S;
// 节点结构
typedef struct {
    uint8_t node_id; // 节点本地id
    Identity_E current_identity; // 节点当前身份
    Node_State_E node_state; // 节点当前状态
    uint8_t is_connected; // 节点是否入网
    uint8_t is_synchronized; // 节点是否同步
    uint8_t is_active; // 节点是否活跃
    uint8_t frame_num; // 节点当前帧号
    uint8_t timeslot_num; // 节点当前时隙
    uint8_t network_type; //网络类型 0:大网 1:小网1 2:小网2
    TimeSlot_Tab_S timeslot_tab; // 节点当前时隙分配表
    TimeSlot_Tab_S subnet_ts_tab; // 节点当前小网时隙分配表
    Neighbor_S neighbor_tab[MAX_NODE_CNT]; // 邻居表
} Node_Struct_S;

/************************ 消息结构体 ************************/

/******************* 时隙中断线程 *******************/
// 时隙中断消息结构体
typedef struct {

} Msg_TsIrp_S;

/******************* 数据读取与解析线程 *******************/
// 测距结果消息结构体
typedef struct {
    uint8_t sender_node_id; // 发送节点ID
    uint8_t receiver_node_id; // 接收节点ID
    uint8_t rng_rst; // 测距结果
} Msg_RngRst_S;

// 时隙编号消息结构体
typedef struct {
    uint8_t timeslot_num; // 时隙编号
} Msg_TsSeqNum_S;

// 时隙0同步消息结构体
typedef struct {
    uint8_t sender_node_id; // 发送节点ID 
    uint8_t receiver_node_id; // 接收节点ID 
    uint8_t data_type; // 数据类型 
    uint8_t data_len; // 数据长度
    uint16_t timeSlot_allocation[47]; // 传输时隙分配数组
} Msg_Ts0_S;

// 时隙1同步消息结构体
typedef struct {
    uint8_t sender_node_id; // 发送节点ID 
    uint8_t receiver_node_id; // 接收节点ID 
    uint8_t data_type; // 数据类型 
    uint8_t data_len; // 数据长度
    uint16_t timeSlot_allocation[33]; // 传输时隙分配数组
    uint8_t base_allocation[6]; // 基座分配数组
    uint8_t connection_status[14]; // 连接状态数组
    uint8_t space_timeslot_count; // 动态时隙数量
} Msg_Ts1_S;

// 升降级消息结构体
typedef struct {
    uint8_t sender_node_id; // 发送节点ID
    uint8_t next_hop_node_id; // 下一跳节点ID
    uint8_t target_node_id; // 目标节点ID
    Identity_E target_identity; // 目标身份
} Msg_RoleChg_S;

// 自主工作模式消息结构体
typedef struct {
    uint8_t auto_mode; // 自主工作模式
} Msg_AutoMode_S;

// 申请释放时隙消息结构体
typedef struct {
    uint8_t target_node_id; // 目标节点ID
    uint8_t timeslot_num; // 时隙编号
    uint8_t slot_chg_type; // 时隙申请释放类型
} Msg_SlotChg_S;

// 时隙更新失败消息结构体
typedef struct {
    TimeSlot_S timeslot; // 时隙信息
    uint8_t slot_chg_type; // 时隙申请释放类型
} Msg_SlotChgfail_S;

// 邻居表消息结构体
typedef struct {
    uint8_t sender_node_id; // 节点ID
    Neighbor_S neighbor_tab[MAX_NODE_CNT]; // 邻居表
} Msg_NeighborTbl_S; 

// 位置消息结构体
typedef struct {
    uint8_t sender_node_id; // 节点ID
    uint8_t X; // X坐标
    uint8_t Y; // Y坐标
} Msg_Position_S;

// 入网申请消息结构体
typedef struct {
    uint8_t buffer_type; // 缓冲区类型
} Msg_Join_S;

// 入网申请结果消息结构体
typedef struct {
    uint8_t join_result; // 入网申请结果
    uint8_t net_num; // 网络编号
} Msg_JoinResult_S;

// 脱网消息结构体
typedef struct {
    uint8_t target_node_id; // 目标节点ID
} Msg_LeaveNet_S;

// 升降级转发消息结构体
typedef struct {
    uint8_t rolechgfwd_result;
} Msg_RoleChgFwd_S;

// 升降级确认消息结构体
typedef struct {
    uint8_t rolechg_result; // 升降级结果
    uint8_t target_node_id; // 目标节点ID
    Identity_E local_identity; // 当前身份
} Msg_RoleChgAck_S;

// 接收错误消息结构体
typedef struct {
    uint8_t rec_false; // 接收错误
} Msg_RecvFalse_S;

/******************* 数据命令下发线程 *******************/
// 测距命令结构体
typedef struct {
    uint8_t Rng_identity; // 测距身份 0:被动 1:主动
    uint8_t Rng_target_node_id; // 测距对象节点ID
} Cmd_Rng_S;

// 发送数据命令结构体
typedef struct {
    uint8_t timeslot_num; // 时隙编号
    uint8_t network_type; // 网络类型 0:大网 1:小网1 2:小网2
    // uint8_t receiver_node_id; // 接收节点ID 0:广播
    // uint8_t timeslot_func; // 时隙功能标识 1:测距 0:传输
} Cmd_SendData_S;

/******************* 总控线程 *******************/
// 警报类型枚举
typedef enum {
    ALARM_TYPE_ROLE_UP_FAIL,  // 升级失败
    ALARM_TYPE_ROLE_DOWN_FAIL,  // 降级失败
    ALARM_TYPE_JOIN_TIMEOUT,      // 入网超时
    ALARM_TYPE_SLOT_APPLY_FAIL,      // 时隙申请失败
    ALARM_TYPE_SLOT_CANCEL_FAIL,      // 时隙释放失败
    ALARM_TYPE_UNKNOWN_ERROR      // 未知错误
} Alarm_Type_E;

// 状态反馈消息结构体
typedef struct {
    Node_State_E pre_state;   // 转换前状态
    Node_State_E post_state;  // 转换后状态
    uint8_t node_id;          // 状态发生变化的节点ID
}Msg_StateRpt_S;

// 警报消息结构体
typedef struct {
    Alarm_Type_E alarm_type;      // 警报类型
    uint8_t node_id;              // 目标节点ID
    uint8_t error_code;           // 失败原因码（0=无，1=资源不足，2=超时等）
    uint8_t reserve;              // 预留字段
} Msg_Alarm_S; 

// 配置结果消息结构体
typedef struct {

}Msg_CfgResult_S;

// 数据上报消息结构体
typedef struct {
    uint8_t data;
}Msg_DataRpt_S;

// 升降级命令结构体
typedef struct {
    uint8_t node_id; // 目标节点ID
    Identity_E role; // 目标角色
}Cmd_RoleChg_S;

// 申请释放时隙命令结构体
typedef struct {
    uint8_t node_id; // 目标节点ID
    uint8_t slot_num; // 时隙号
    uint8_t slot_type; // 申请/释放标识
    uint8_t timeslot_func; // 时隙功能标识 1:测距 0:传输

}Cmd_SlotChg_S;

// 网络重构命令结构体
typedef struct {

}Cmd_RebuildNet_S;

// 设置参数命令结构体
typedef struct {
    uint8_t cmd_type; // 命令类型（00=节点身份，01=网络启动，02=网络自主运行...）
    uint8_t reserve; // 预留字段
}Cmd_SetParam_S;

/************************ 定时器线程 ************************/
// // 定时器超时事件结构体
// typedef struct {
//     Tmr_Type_E     tmr_type;      // 超时的定时器类型
//     uint32_t      obj_id;        // 关联对象标识：哪个节点的定时器超时
// } Msg_TmrTimeout_S;

// 初始化状态机线程
int statemachine_init(void); 

// 销毁状态机线程
void statemachine_destroy(void); 

// 状态机应用函数
void msg_ts_parsing(const NetMsg_S *msg, Node_Struct_S *local_node);
// TimeSlot_Tab_S send_ts_filt(const TimeSlot_Tab_S *timeSlot_tab, uint8_t node_id);
uint8_t is_send_ts(Node_Struct_S local_node);
uint8_t is_ts_allocated(const TimeSlot_Tab_S *slot);
uint8_t upd_neighbor_tbl(Neighbor_S *neighbor_tab, uint8_t sender_node_id, uint8_t work_mode);
void timeout_handle(const Msg_TmrTimeout_S *timeout_msg, Node_Struct_S *local_node);

#endif // __STATEMACHINE_THREAD_H__