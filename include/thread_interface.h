#ifndef THREAD_INTERFACE_H
#define THREAD_INTERFACE_H

#include "common.h"

// 数据下发线程接口：DataSend_Send
// 功能：根据网络类型、发送模式、数据类型、节点ID发送数据
int DataSend_Send(NetType netType, SendMode sendMode, DataType dataType, 
                 uint8_t node_id, const uint8_t* data, uint8_t data_len);

// 数据下发线程接口：DataSend_GetBufferStatus
// 功能：获取指定时隙类型的缓冲区状态
int DataSend_GetBufferStatus(SlotType slotType, BufferStatusType* status);

// 总控线程接口：MasterCtrl_MsgAdd
// 功能：将发送消息填充到消息队列，包含命令类型、数据指针、数据长度
int MasterCtrl_MsgAdd(Msg_Type_E msgType, void* data, uint8_t data_len);

// 发送数据帧
int send_data_frame(int sockfd, uint8_t cmd, uint16_t body_len, const uint8_t* body);

// 修改状态机状态（线程安全）
void set_proto_state(ProtoState_t new_state);

// Socket线程发送状态切换消息到消息队列
int send_state_change_msg(ProtoState_t new_state);

// Socket线程发送PC数据转发消息到消息队列
int send_pc_data_forward_msg(const uint8_t* data, uint16_t data_len);

// 处理PC指令
void handle_pc_command(int client_fd, uint8_t cmd, uint16_t body_len, uint8_t* body);

// 线程函数声明
void* controller_server_thread(void* arg);
void* interrupt_thread(void* arg);
void* proto_state_machine_thread(void* arg);
void* data_receive_thread(void* arg);
void* data_send_thread(void* arg);
void* timer_thread(void* arg);

// 状态机线程接口
int statemachine_init(void);
void statemachine_destroy(void);

// 定时器线程接口
int timer_init(void);
void timer_destroy(void);
int tmr_ctrl_request(Tmr_CtrlReq_S *req);

// 状态机消息处理函数
int handle_ts_seq_num(NetMsg_S *msg);
int handle_ts0(NetMsg_S *msg);

#endif // THREAD_INTERFACE_H
