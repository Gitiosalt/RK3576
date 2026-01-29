#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <pthread.h>
#include <string.h>
#include <stdint.h>
#include "../include/msg_queue.h"
#include "../include/timer_thread.h"
#include "../include/statemachine_thread.h"
// #include "../include/XY_network.h"

/**
 * @brief  时隙消息解析函数
 * @param  NetMsg_S 统一消息结构
 * @param  node_id 本地节点ID
 * @return TimeSlot_Tab_S 时隙分配表
 */
void msg_ts_parsing(const NetMsg_S *msg, Node_Struct_S *local_node)
{
    if (local_node == NULL) {
        return; // 参数无效，直接返回
    }
    
    uint8_t *raw_data = NULL;
    uint16_t allocation_len = 0;
    
    // 判断消息类型
    if (msg->msg_type == Msg_Ts0) {
        // 解析时隙0消息
        Msg_Ts0_S ts0_msg;
        memcpy(&ts0_msg, msg->data_buf, sizeof(Msg_Ts0_S));
        
        // 获取传输时隙分配数组和长度
        raw_data = (uint8_t *)&ts0_msg.timeSlot_allocation[0];
        allocation_len = sizeof(ts0_msg.timeSlot_allocation); // 47个uint16_t元素，总长度为47*2=94字节
        local_node->timeslot_tab.frame_num = 0;
        local_node->timeslot_tab.network_type = 0; 
        
    } else if (msg->msg_type == Msg_Ts1) {
        // 解析时隙1消息
        Msg_Ts1_S ts1_msg;
        memcpy(&ts1_msg, msg->data_buf, sizeof(Msg_Ts1_S));
        
        // 获取传输时隙分配数组和长度
        raw_data = (uint8_t *)&ts1_msg.timeSlot_allocation[0];
        allocation_len = sizeof(ts1_msg.timeSlot_allocation); // 33个uint16_t元素，总长度为33*2=66字节
        local_node->timeslot_tab.frame_num = 1;
        local_node->timeslot_tab.network_type = 0; 
        
        // 解析连接状态数组connection_status[14]
        bool found = false;
        bool connected = false;
        
        for (uint8_t i = 0; i < sizeof(ts1_msg.connection_status); i++) {
            uint8_t byte = ts1_msg.connection_status[i];
            uint8_t node_id = byte >> 1; // 高7位是节点ID
            uint8_t status = byte & 0x01; // 低1位是连接状态
            
            if (node_id == local_node->node_id) {
                found = true;
                connected = (status == 1);
                break;
            }
        }
        
        // 根据解析结果更新本地节点连接状态
        if (found && connected) {
            local_node->is_connected = TRUE;
            printf("[状态机] 连接状态数组中找到本节点，连接状态为已连接！\n");
        } else {
            local_node->is_connected = FALSE;
            printf("[状态机] 连接状态数组中未找到本节点或连接状态为未连接！\n");
        }
        
    } else {
        // 不是时隙0或时隙1消息，直接返回
        return;
    }
    
    // 解析传输时隙分配数组，每2个字节代表一个时隙分配
    // 根据消息类型确定起始填充位置和最大填充项数
    uint8_t start_pos = (msg->msg_type == Msg_Ts0) ? 0 : 47;
    uint8_t max_items = (msg->msg_type == Msg_Ts0) ? 47 : 33;
    
    for (uint16_t i = 0; i < allocation_len && (i / 2) < max_items; i += 2) {
        if (i + 1 >= allocation_len) {
            break; // 防止越界
        }
        
        // 计算当前分配在数组内的位置作为时隙号
        uint8_t timeslot_num = start_pos + (uint8_t)(i / 2);
        
        // 确保不超过最大时隙数
        if (timeslot_num >= sizeof(local_node->timeslot_tab.timeslot_allocation) / sizeof(local_node->timeslot_tab.timeslot_allocation[0])) {
            break;
        }
        
        // 解析第一个Byte：高7位为发送节点，低一位为传时隙功能标识
        uint8_t first_byte = raw_data[i];
        uint8_t sender_node_id = first_byte >> 1; // 高7位
        uint8_t timeslot_func = first_byte & 0x01; // 低1位
        
        // 解析第二个Byte：高7位为接受节点，低一位为传输内容标识
        uint8_t second_byte = raw_data[i + 1];
        uint8_t receiver_node_id = second_byte >> 1; // 高7位
        uint8_t trans_content = second_byte & 0x01; // 低1位

        if ((sender_node_id == local_node->node_id && trans_content == 0) 
        || (timeslot_func == 1 && receiver_node_id == local_node->node_id && trans_content == 0)) { // 匹配发送时隙和被动测距时隙

            local_node->timeslot_tab.timeslot_allocation[timeslot_num].is_allocated = TRUE;           
        }
        else { 
            local_node->timeslot_tab.timeslot_allocation[timeslot_num].is_allocated = FALSE;
        }
        
        
        // 填充时隙分配表
        local_node->timeslot_tab.timeslot_allocation[timeslot_num].timeslot_num = timeslot_num;
        local_node->timeslot_tab.timeslot_allocation[timeslot_num].sender_node_id = sender_node_id;
        local_node->timeslot_tab.timeslot_allocation[timeslot_num].receiver_node_id = receiver_node_id;
        local_node->timeslot_tab.timeslot_allocation[timeslot_num].timeslot_func = timeslot_func;
        local_node->timeslot_tab.timeslot_allocation[timeslot_num].trans_content = trans_content;

        
    }
    
    // 完整打印解析后的时隙分配表
    printf("\n=================================================\n");
    printf("          时隙分配表 (帧号: %d 网络类型: %d)          \n", local_node->timeslot_tab.frame_num, local_node->timeslot_tab.network_type);
    printf("=================================================\n");
    printf("| 时隙 | 发送节点 | 接收节点 | 功能 | 内容 | 分配状态 |\n");
    printf("=================================================\n");
    
    // 遍历时隙分配表，打印所有时隙项（包括0项）
    for (uint8_t i = 0; i < sizeof(local_node->timeslot_tab.timeslot_allocation) / sizeof(local_node->timeslot_tab.timeslot_allocation[0]); i++) {
        const TimeSlot_S *slot = &local_node->timeslot_tab.timeslot_allocation[i];
        
        printf("| %3d | %8d | %8d | %4d | %4d | %9s |\n", 
               slot->timeslot_num, 
               slot->sender_node_id, 
               slot->receiver_node_id, 
               slot->timeslot_func, 
               slot->trans_content,
               slot->is_allocated ? "true" : "false");
    }
    
    printf("=================================================\n\n");
}

// /**
//  * @brief  发送时隙筛选函数
//  * @param  timeSlot_tab 时隙分配表
//  * @param  node_id 节点ID
//  * @return Send_Ts_Tab_S 发送时隙表
//  */
// TimeSlot_Tab_S send_ts_filt(const TimeSlot_Tab_S *timeSlot_tab, uint8_t node_id)
// {
//     TimeSlot_Tab_S send_ts_tab = {0}; // 初始化发送时隙表
//     send_ts_tab.frame_num = timeSlot_tab->frame_num;
    
//     // 遍历时隙分配表，筛选出匹配的时隙
//     for (uint8_t i = 0; i < TIME_SLOT_TAB_CNT; i++) {
//         const TimeSlot_S *slot = &timeSlot_tab->timeslot_allocation[i];
//         if (slot->sender_node_id == node_id && slot -> trans_content == 0) { // 匹配发送时隙
//             // 复制匹配时隙到发送时隙表
//             send_ts_tab.timeslot_allocation[i] = *slot;
//         }
//         else if (slot->timeslot_func == 1 && slot->receiver_node_id == node_id && slot->trans_content == 0) { // 匹配被动测距时隙
//             // 复制测距时隙到发送时隙表
//             send_ts_tab.timeslot_allocation[i] = *slot;
//         }
//     }
//     return send_ts_tab;
// }
/**
 * @brief  判断下一时隙是否为发送时隙及发送网络类型
 * @param  local_node 本地节点信息
 * @return uint8_t 返回值使用位掩码表示：
 *         位0: 0=传输时隙，1=测距时隙
 *         位1-2: 00=不在大网发送，01=在大网发送
 *         位3-4: 00=不在小网发送，01=在小网发送
 *         示例：
 *         0x02: 在大网发送传输时隙
 *         0x03: 在大网发送测距时隙
 *         0x08: 在小网发送传输时隙
 *         0x09: 在小网发送测距时隙
 *         0x0A: 同时在大网和小网发送传输时隙
 *         0x0B: 同时在大网和小网发送测距时隙
 */
uint8_t is_send_ts(Node_Struct_S local_node)
{
    uint8_t result = 0x00; // 默认非发送时隙
    uint8_t next_timeslot = (local_node.timeslot_num + 1) % TIME_SLOT_TAB_CNT; // 下一时隙编号
    
    Cmd_SendData_S send_data_cmd = {0};
    Cmd_Rng_S rng_cmd = {0};

    // 检查大网时隙分配表
    TimeSlot_S *big_net_slot = &local_node.timeslot_tab.timeslot_allocation[next_timeslot];
    if (big_net_slot->is_allocated) {
        if (big_net_slot->timeslot_func == 0 && big_net_slot->sender_node_id == local_node.node_id) {// 大网传输时隙
            send_data_cmd.timeslot_num = local_node.timeslot_num; 
            send_data_cmd.network_type = 0; // 网络类型
        
            NetMsg_S msg = {STATE_MACHINE_THREAD, DATA_SEND_THREAD, Cmd_SendData, sizeof(Cmd_SendData_S), {0}};
            memcpy(msg.data_buf, &send_data_cmd, sizeof(Cmd_SendData_S));
            msg_queue_push(&msg); // 发送发送数据命令给数据发送线程

            result |= 0x02; // 设置大网发送标志
        } 
        else if (big_net_slot->timeslot_func == 1 && 
            (big_net_slot->sender_node_id == local_node.node_id || big_net_slot->receiver_node_id == local_node.node_id)) {// 大网测距时隙
            if(big_net_slot->sender_node_id == local_node.node_id){
                rng_cmd.Rng_identity = 1; // 主动测距
                rng_cmd.Rng_target_node_id = big_net_slot->receiver_node_id; // 测距对象节点ID
            }
            else if(big_net_slot->receiver_node_id == local_node.node_id){
                rng_cmd.Rng_identity = 0; // 被动测距
                rng_cmd.Rng_target_node_id = big_net_slot->sender_node_id; // 测距对象节点ID
            }
        
            NetMsg_S msg = {STATE_MACHINE_THREAD, DATA_SEND_THREAD, Cmd_Rng, sizeof(Cmd_Rng_S), {0}};
            memcpy(msg.data_buf, &rng_cmd, sizeof(Cmd_Rng_S));
            msg_queue_push(&msg); // 发送测距命令给数据发送线程

            result |= 0x01; // 设置测距时隙标志
            result |= 0x02; // 设置大网发送标志
        }
    }
    
    // 检查小网时隙分配表
    TimeSlot_S *small_net_slot = &local_node.subnet_ts_tab.timeslot_allocation[next_timeslot];
    if (small_net_slot->is_allocated) {
        if (small_net_slot->timeslot_func == 0 && small_net_slot->sender_node_id == local_node.node_id) {// 小网传输时隙
            send_data_cmd.timeslot_num = local_node.timeslot_num; 
            send_data_cmd.network_type = local_node.subnet_ts_tab.network_type; // 网络类型
        
            NetMsg_S msg = {STATE_MACHINE_THREAD, DATA_SEND_THREAD, Cmd_SendData, sizeof(Cmd_SendData_S), {0}};
            memcpy(msg.data_buf, &send_data_cmd, sizeof(Cmd_SendData_S));
            msg_queue_push(&msg); // 发送发送数据命令给数据发送线程

            result |= 0x08; // 设置小网发送标志
        } else if (small_net_slot->timeslot_func == 1 && 
            (small_net_slot->sender_node_id == local_node.node_id || small_net_slot->receiver_node_id == local_node.node_id)) {// 小网测距时隙
            if(small_net_slot->sender_node_id == local_node.node_id){
                rng_cmd.Rng_identity = 1; // 主动测距
                rng_cmd.Rng_target_node_id = small_net_slot->receiver_node_id; // 测距对象节点ID
            }
            else if(small_net_slot->receiver_node_id == local_node.node_id){
                rng_cmd.Rng_identity = 0; // 被动测距
                rng_cmd.Rng_target_node_id = small_net_slot->sender_node_id; // 测距对象节点ID
            }
        
            NetMsg_S msg = {STATE_MACHINE_THREAD, DATA_SEND_THREAD, Cmd_Rng, sizeof(Cmd_Rng_S), {0}};
            memcpy(msg.data_buf, &rng_cmd, sizeof(Cmd_Rng_S));
            msg_queue_push(&msg); // 发送测距命令给数据发送线程
            result |= 0x01; // 设置测距时隙标志
            result |= 0x08; // 设置小网发送标志
        }
    }
    
    return result;
}
/**
 * @brief  判断本节点是否被分配时隙
 * @param  slot 时隙
 * @return int timeslot_num 被分配的第一个时隙编号 -1 未被分配
 */
uint8_t is_ts_allocated(const TimeSlot_Tab_S *slot)
{
    if (slot == NULL) {
        return -1; // 参数无效，返回未分配
    }
    
    // 遍历所有时隙
    for (uint8_t i = 0; i < TIME_SLOT_TAB_CNT; i++) {
        const TimeSlot_S *current_slot = &slot->timeslot_allocation[i];
        
        // 检查是否是本节点的已分配时隙
        if (current_slot->sender_node_id == LOCAL_NODE_ID && current_slot->is_allocated) {
            return current_slot->timeslot_num; // 返回找到的第一个时隙编号
        }
    }
    
    return -1; // 未找到本节点的分配时隙
}
/**
 * @brief  更新邻居表
 * @param  neighbor_tab 本地邻居表
 * @param  sender_node_id 发送节点ID
 * @param  work_mode 工作模式：1-收到心跳消息，0-心跳超时
 * @return int 1 成功 0 邻居表无更新 -1 失败
 */
uint8_t upd_neighbor_tbl(Neighbor_S *neighbor_tab, uint8_t sender_node_id, uint8_t work_mode)
{
    // 参数校验
    if (neighbor_tab == NULL || sender_node_id == 0) {
        return -1; // 参数无效，返回失败
    }
    
    uint8_t is_updated = 0; // 更新标志，0表示无更新，1表示有更新
    uint8_t found = 0; // 是否已找到该节点的标志
    
    // 遍历邻居表，处理发送节点ID
    for (uint8_t i = 0; i < MAX_NODE_CNT; i++) {
        Neighbor_S *local_node = &neighbor_tab[i];
        
        // 找到对应的节点表项
        if (local_node->node_id == sender_node_id) {
            found = 1;
            
            if (work_mode == 1) {
                // 工作模式为1：收到心跳消息
                // 更新超时次数为0
                if (local_node->time_out_cnt != 0) {
                    local_node->time_out_cnt = 0;
                    is_updated = 1;
                }
                // 设置节点为已连接
                if (!local_node->is_connected) {
                    local_node->is_connected = TRUE;
                    is_updated = 1;
                }
            } else if (work_mode == 0) {
                // 工作模式为0：心跳超时
                // 超时次数+1
                local_node->time_out_cnt++;
                is_updated = 1;

                Tmr_CtrlReq_S req = {TMR_OP_RESET, TMR_HEARTBEAT, sender_node_id, TMR_HEARTBEAT_TIMEOUT_MS}; // 重置心跳定时器
                if(tmr_ctrl_request(&req) == -1){ // 重置心跳定时器失败
                    Tmr_CtrlReq_S req1 = {TMR_OP_START, TMR_HEARTBEAT, sender_node_id, TMR_HEARTBEAT_TIMEOUT_MS}; // 启动心跳定时器
                    if(tmr_ctrl_request(&req1) == -1){ // 启动失同步定时器失败
                        printf("[状态机][FALSE]SYN_TRUE_CONNECTING NeighborTbl 定时器表已满！\n");
                    }
                }
                
                // 检查是否超过最大超时次数
                if (local_node->time_out_cnt > TMR_HEARTBEAT_TIMEOUT_MAX) {
                    // 删除表项（将node_id设为0表示无效）
                    memset(local_node, 0, sizeof(Neighbor_S));
                }
            }
            break;
        }   
    }
    
    // 如果工作模式为1且节点不存在，尝试添加到邻居表
    if (work_mode == 1 && !found) {
        for (uint8_t i = 0; i < MAX_NODE_CNT; i++) {
            Neighbor_S *local_node = &neighbor_tab[i];
            
            // 查找空位置（node_id为0表示空）
            if (local_node->node_id == 0) {
                // 添加新节点
                local_node->node_id = sender_node_id;
                local_node->is_connected = TRUE;
                local_node->time_out_cnt = 0;
                is_updated = 1;
                break;
            }
        }
    }
    
    // 根据更新标志返回结果
    return is_updated ? 1 : 0;
}
/**
 * @brief  超时事件处理函数
 * @param  timeout_msg 超时消息
 * @param  local_node 本地节点信息
 */
void timeout_handle(const Msg_TmrTimeout_S *timeout_msg, Node_Struct_S *local_node)
{   
    // 根据定时器类型进行处理
    switch (timeout_msg->tmr_type) {
        case TMR_NONE:
            // 无效定时器类型，忽略
            printf("[WARNING] timeout_handle: Invalid timer type TMR_NONE\n");
            break;
            
        case TMR_SYNC_LOST:// 失同步定时器超时处理
            // 删除时隙分配表、子网时隙分配表、邻居表
            memset(&local_node -> timeslot_tab, 0, sizeof(TimeSlot_Tab_S));
            memset(&local_node -> subnet_ts_tab, 0, sizeof(TimeSlot_Tab_S));
            memset(&local_node -> neighbor_tab, 0, sizeof(local_node -> neighbor_tab));

            // 删除所有定时器
            tmr_delete_all();
            
            return;
            break;
            
        case TMR_HEARTBEAT:// 心跳定时器超时处理
            // 更新邻居表，超时次数+1
            upd_neighbor_tbl(local_node -> neighbor_tab, timeout_msg -> obj_id, 0);
            
            break;
            
        case TMR_INIT:
            // 初始化定时器超时处理
            printf("[INFO] timeout_handle: TMR_INIT timeout\n");
            // TODO: 实现初始化超时处理逻辑
            break;
            
        case TMR_BACKOFF:
            // 防碰撞定时器超时处理
            printf("[INFO] timeout_handle: TMR_BACKOFF timeout\n");
            // TODO: 实现防碰撞超时处理逻辑
            break;
            
        case TMR_ROLE_CHG:
            // 升降级定时器超时处理
            printf("[INFO] timeout_handle: TMR_ROLE_CHG timeout\n");
            // TODO: 实现升降级超时处理逻辑
            break;
            
        case TMR_LEAVE_NET:
            // 脱网定时器超时处理
            printf("[INFO] timeout_handle: TMR_LEAVE_NET timeout\n");
            // TODO: 实现脱网超时处理逻辑
            break;
            
        default:
            // 未知定时器类型
            printf("[WARNING] timeout_handle: Unknown timer type %d\n", timeout_msg->tmr_type);
            break;
    }
    return;
}