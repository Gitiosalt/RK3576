#include "../include/common.h"
#include "../include/thread_interface.h"

// 数据下发线程接口：DataSend_Send
// 功能：根据网络类型、发送模式、数据类型、节点ID发送数据
int DataSend_Send(NetType netType, SendMode sendMode, DataType dataType, 
                 uint8_t node_id, const uint8_t* data, uint8_t data_len) {
    printf("[数据下发] 发送数据：网络类型=%d, 发送模式=%d, 数据类型=%d, 节点ID=%d, 数据长度=%d\n", 
           netType, sendMode, dataType, node_id, data_len);
    
    NetMsg_S send_msg;
    send_msg.msg_src = STATE_MACHINE_THREAD;
    send_msg.msg_dst = DATA_SEND_THREAD;
    send_msg.msg_type = Cmd_SendData;
    send_msg.data_len = (data_len > 128) ? 128 : data_len;
    if (data_len > 0 && data != NULL) {
        memcpy(send_msg.data_buf, data, send_msg.data_len);
    }
    
    int ret = msg_queue_push(&send_msg);
    if (ret == -1) {
        perror("[数据下发] 发送数据到消息队列失败");
        return -2;
    }
    
    return 0;
}

// 数据下发线程接口：DataSend_GetBufferStatus
// 功能：获取指定时隙类型的缓冲区状态
int DataSend_GetBufferStatus(SlotType slotType, BufferStatusType* status) {
    if (status == NULL) {
        fprintf(stderr, "[数据下发] 无效的状态指针\n");
        return -1;
    }
    
    printf("[数据下发] 获取缓冲区状态：时隙类型=%d\n", slotType);
    
    // 实现逻辑：
    // 1. 根据时隙类型查询对应的缓冲区
    // 2. 返回缓冲区状态
    
    // 示例实现：模拟缓冲区状态查询
    // 实际应用中应该查询真实的缓冲区状态
    switch (slotType) {
        case SLOT_TYPE_TRANSMIT:
            *status = BUFFER_USED;
            break;
        case SLOT_TYPE_DISTANCE:
            *status = BUFFER_EMPTY;
            break;
        case SLOT_TYPE_0:
            *status = BUFFER_USED;
            break;
        case SLOT_TYPE_1:
            *status = BUFFER_EMPTY;
            break;
        default:
            *status = BUFFER_EMPTY;
            break;
    }
    
    return 0;
}

// 总控线程接口：MasterCtrl_MsgAdd
// 功能：将发送消息填充到消息队列，包含命令类型、数据指针、数据长度
int MasterCtrl_MsgAdd(Msg_Type_E msgType, void* data, uint8_t data_len) {
    printf("[总控线程] 添加消息：消息类型=%d, 数据长度=%d\n", msgType, data_len);
    
    NetMsg_S send_msg;
    send_msg.msg_src = STATE_MACHINE_THREAD;
    send_msg.msg_dst = DATA_SEND_THREAD;
    send_msg.msg_type = msgType;
    send_msg.data_len = (data_len > 128) ? 128 : data_len;
    
    if (data_len > 0 && data != NULL) {
        memcpy(send_msg.data_buf, data, send_msg.data_len);
    }
    
    int ret = msg_queue_push(&send_msg);
    if (ret == -1) {
        perror("[总控线程] 发送数据到消息队列失败");
        return -2;
    }
    
    return 0;
}

// 发送数据帧（UDP版本）
int send_data_frame(int sockfd, uint8_t cmd, uint16_t body_len, const uint8_t* body) {
    if (sockfd < 0) {
        fprintf(stderr, "无效的Socket描述符：%d\n", sockfd);
        return -1;
    }

    size_t frame_total_len = sizeof(uint16_t) + sizeof(uint8_t) + body_len;
    uint8_t* frame_buf = (uint8_t*)malloc(frame_total_len);
    if (frame_buf == NULL) {
        perror("malloc frame buffer failed");
        return -2;
    }

    uint16_t net_body_len = htons(body_len);
    memcpy(frame_buf, &net_body_len, sizeof(uint16_t));
    frame_buf[2] = cmd;
    if (body_len > 0 && body != NULL) {
        memcpy(frame_buf + 3, body, body_len);
    }

    ssize_t sent = sendto(sockfd, frame_buf, frame_total_len, 0, 
                        (struct sockaddr*)&g_client_addr, sizeof(g_client_addr));
    free(frame_buf);

    if (sent == -1) {
        perror("send frame failed");
        return -3;
    }

    printf("[发送帧] 指令码:0x%02X, 数据体长度:%d字节, 总长度:%zd字节\n", 
           cmd, body_len, frame_total_len);
    return 0;
}


// 修改状态机状态（线程安全，保留原有逻辑）
void set_proto_state(ProtoState_t new_state) {
    pthread_mutex_lock(&g_state_machine_mutex);
    if (g_current_state != new_state) {
        printf("[状态机] 状态切换：%d → %d (%s)\n", g_current_state, new_state,
               new_state == STATE_IDLE ? "IDLE" :
               new_state == STATE1 ? "STATE1(NETWORK_START)" :
               new_state == STATE2 ? "STATE2(AUTO_RUN)" :
               new_state == STATE3 ? "STATE3(MX_MODE)" :
               new_state == STATE4 ? "STATE4(REPLACE_CHAIN)" : "STATE5(BASE_SET)");
        g_current_state = new_state;
    }
    pthread_mutex_unlock(&g_state_machine_mutex);
}

// 总控线程发送状态切换消息到消息队列1
int send_state_change_msg(ProtoState_t new_state) {
    NetMsg_S state_msg;
    state_msg.msg_src = STATE_MACHINE_THREAD;
    state_msg.msg_dst = STATE_MACHINE_THREAD;
    state_msg.msg_type = Msg_Other;
    state_msg.data_len = 1;
    state_msg.data_buf[0] = (uint8_t)new_state;

    int ret = msg_queue_push(&state_msg);
    if (ret == -1) {
        perror("[总控线程] 发送状态切换消息失败");
        return -2;
    }
    printf("[总控线程] 发送状态切换消息：%d\n", new_state);
    return 0;
}

// 总控线程发送PC数据转发消息到消息队列1
int send_pc_data_forward_msg(const uint8_t* data, uint16_t data_len) {
    if (data_len > 128) {
        fprintf(stderr, "[总控线程] PC数据长度超出限制：%d\n", data_len);
        return -3;
    }

    NetMsg_S data_msg;
    data_msg.msg_src = STATE_MACHINE_THREAD;
    data_msg.msg_dst = STATE_MACHINE_THREAD;
    data_msg.msg_type = Msg_Other;
    data_msg.data_len = data_len;
    if (data_len > 0 && data != NULL) {
        memcpy(data_msg.data_buf, data, data_len);
    }

    int ret = msg_queue_push(&data_msg);
    if (ret == -1) {
        perror("[总控线程] 发送PC数据转发消息失败");
        return -2;
    }
    printf("[总控线程] 发送PC数据转发消息，长度：%d\n", data_len);
    return 0;
}

// 处理PC指令
void handle_pc_command(int client_fd, uint8_t cmd, uint16_t body_len, uint8_t* body) {
    switch(cmd) {
        // PC→MX 指令：发送状态切换消息到队列
        case CMD_NETWORK_START:
            send_state_change_msg(STATE1); // 替换原set_proto_state
            // 响应：发送大网时隙指令
            send_data_frame(client_fd, CMD_BIG_NET_SLOT, 1, (uint8_t[]) {"1"});
            break;
        case CMD_NETWORK_AUTO_RUN:
            send_state_change_msg(STATE2); // 替换原set_proto_state
            // 响应：发送小网遥测数据
            send_data_frame(client_fd, CMD_SMALL_NET_MSG, 5, (uint8_t[]) {"data1"});
            break;
        case CMD_MX_MODE:
            send_state_change_msg(STATE3); // 替换原set_proto_state
            // 响应：发送接收数据指令
            send_data_frame(client_fd, CMD_RECV_DATA, 3, (uint8_t[]) {"ok"});
            break;
        case CMD_REPLACE_CHAIN:
            send_state_change_msg(STATE4); // 替换原set_proto_state
            // 响应：控制网络指示
            send_data_frame(client_fd, CMD_CONTROL_NET_IND, 2, (uint8_t[]) {"01"});
            break;
        case CMD_BASE_SET:
            send_state_change_msg(STATE5); // 替换原set_proto_state
            // 响应：失去控制指示
            send_data_frame(client_fd, CMD_LOSECONTROL_IND, 2, (uint8_t[]) {"02"});
            break;

        case CMD_GET_ID:
            // 收到PC请求ID，直接回复设备ID
            send_data_frame(client_fd, CMD_SEND_ID, (uint16_t)strlen(ARM_ID), (const uint8_t*)ARM_ID);
            break;

        case CMD_DATA_FORWARD_TEST:
            // 测试PC数据转发功能
            printf("[指令处理] 收到PC数据转发测试指令，长度：%d\n", body_len);
            
            // 将PC数据转发到状态机线程
            int ret = send_pc_data_forward_msg(body, body_len);
            if (ret == 0) {
                printf("[指令处理] PC数据已成功转发到状态机线程\n");
                // 发送确认消息给PC
                send_data_frame(client_fd, CMD_SMALL_NET_MSG, 12, (uint8_t[]) {"data_forward"});
            } else {
                printf("[指令处理] PC数据转发失败\n");
                send_data_frame(client_fd, CMD_SMALL_NET_MSG, 11, (uint8_t[]) {"forward_err"});
            }
            break;

        // PC→MX/GZ1/GZ2 指令：仅打印
        case CMD_CONTROL_COMFIRM:
        case CMD_LOSECONTROL_CONFIRM:
            printf("[指令处理] 收到控制/失去控制确认指令(0x%02X)，数据体：", cmd);
            for(int i=0; i<body_len; i++) printf("%02X ", body[i]);
            printf("\n");
            break;

        // PC→节点 指令：仅打印
        case CMD_SEND_DATA:
        case CMD_CANCEL_RANGE:
        case CMD_RESUME_RANGE:
        case CMD_APPLY_SLOT:
        case CMD_CANCEL_SLOT:
        case CMD_NODE_JOIN_START:
        case CMD_NODE_LEAVE_START:
            printf("[指令处理] 收到节点指令(0x%02X)，数据体：", cmd);
            for(int i=0; i<body_len; i++) printf("%02X ", body[i]);
            printf("\n");
            break;

        default:
            printf("[指令处理] 未知指令(0x%02X)\n", cmd);
            break;
    }
}
