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

static bool statemachine_thread_running; // 状态机线程运行标志
static pthread_t statemachine_tid; // 状态机线程ID
static Msg_Src_E local_thread = STATE_MACHINE_THREAD; // 当前线程名
static Node_Struct_S local_node; // 本节点

// 状态机消息处理函数
typedef Node_State_E (*State_Msg_Handler_Func)(const NetMsg_S *msg); // 状态机消息处理函数指针类型

static Node_State_E State_Msg_Default_Handler(const NetMsg_S *msg);

/************************ SYN_FALSE 未同步 ************************/
static Node_State_E state_synfalse_handle_TsSeqNum(const NetMsg_S *msg);
static Node_State_E state_synfalse_handle_ts0(const NetMsg_S *msg);
static Node_State_E state_synfalse_handle_CmdRoleChg(const NetMsg_S *msg);
static Node_State_E state_synfalse_handle_SetParam(const NetMsg_S *msg);

/************************ SYN_TRUE_CONNECTING 已同步，入网中 ************************/
static Node_State_E state_syntrueconnecting_handle_TsSeqNum(const NetMsg_S *msg);
static Node_State_E state_syntrueconnecting_handle_ts0(const NetMsg_S *msg);
static Node_State_E state_syntrueconnecting_handle_ts1(const NetMsg_S *msg);
static Node_State_E state_syntrueconnecting_handle_NeighborTbl(const NetMsg_S *msg);
static Node_State_E state_syntrueconnecting_handle_Position(const NetMsg_S *msg);
static Node_State_E state_syntrueconnecting_handle_AutoMode(const NetMsg_S *msg);
static Node_State_E state_syntrueconnecting_handle_MsgRoleChg(const NetMsg_S *msg);
static Node_State_E state_syntrueconnecting_handle_LeaveNet(const NetMsg_S *msg);
static Node_State_E state_syntrueconnecting_handle_SetParam(const NetMsg_S *msg);
static Node_State_E state_syntrueconnecting_handle_CmdRoleChg(const NetMsg_S *msg);
static Node_State_E state_syntrueconnecting_handle_TmrTimeout(const NetMsg_S *msg);

/************************ SYN_TRUE_CON_TRUE 已同步，已入网 ************************/
static Node_State_E state_syntruecontrue_handle_TsSeqNum(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_Join(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_ts0(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_ts1(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_RoleChg(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_AutoMode(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_CmdRoleChg(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_NeighborTbl(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_Position(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_LeaveNet(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_SetParam(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_TmrTimeout(const NetMsg_S *msg);

static const State_Msg_Handler_Func state_msg_handler_table[NODE_STATE_MAX_CNT][MSG_TYPE_MAX_CNT] = { // 状态机消息处理函数表
    /************************ 行0: NODE_ON 节点上电 ************************/
    {
        State_Msg_Default_Handler,  // Msg_TsIrp
        State_Msg_Default_Handler,  // Msg_RngRst
        State_Msg_Default_Handler,  // Msg_TsSeqNum
        State_Msg_Default_Handler,  // Msg_Ts0
        State_Msg_Default_Handler,  // Msg_Ts1
        State_Msg_Default_Handler,  // Msg_RoleChg
        State_Msg_Default_Handler,  // Msg_AutoMode
        State_Msg_Default_Handler,  // Msg_SlotChg
        State_Msg_Default_Handler,  // Msg_SlotChgfail
        State_Msg_Default_Handler,  // Msg_NeighborTbl
        State_Msg_Default_Handler,  // Msg_Position
        State_Msg_Default_Handler,  // Msg_Join
        State_Msg_Default_Handler,  // Msg_JoinResult
        State_Msg_Default_Handler,  // Msg_LeaveNet
        State_Msg_Default_Handler,  // Msg_RoleChgFwd
        State_Msg_Default_Handler,  // Msg_RoleChgAck
        State_Msg_Default_Handler,  // Msg_RecvFalse
        State_Msg_Default_Handler,  // Cmd_Rng
        State_Msg_Default_Handler,  // Cmd_SendData
        State_Msg_Default_Handler,  // Msg_StateRpt
        State_Msg_Default_Handler,  // Msg_Alarm
        State_Msg_Default_Handler,  // Msg_CfgResult
        State_Msg_Default_Handler,  // Msg_DataRpt
        State_Msg_Default_Handler,  // Cmd_RoleChg
        State_Msg_Default_Handler,  // Cmd_SlotChg
        State_Msg_Default_Handler,  // Cmd_RebuildNet
        State_Msg_Default_Handler,  //Cmd_SetParam
        State_Msg_Default_Handler   // Msg_TmrTimeout
    },
    /************************ 行1: SYN_FALSE 未同步 ************************/
    {
        State_Msg_Default_Handler,  // Msg_TsIrp
        State_Msg_Default_Handler,  // Msg_RngRst
        state_synfalse_handle_TsSeqNum,  // Msg_TsSeqNum
        state_synfalse_handle_ts0,  // Msg_Ts0
        State_Msg_Default_Handler,  // Msg_Ts1
        State_Msg_Default_Handler,  // Msg_RoleChg
        State_Msg_Default_Handler,  // Msg_AutoMode
        State_Msg_Default_Handler,  // Msg_SlotChg
        State_Msg_Default_Handler,  // Msg_SlotChgfail
        State_Msg_Default_Handler,  // Msg_NeighborTbl
        State_Msg_Default_Handler,  // Msg_Position
        State_Msg_Default_Handler,  // Msg_Join
        State_Msg_Default_Handler,  // Msg_JoinResult
        State_Msg_Default_Handler,  // Msg_LeaveNet
        State_Msg_Default_Handler,  // Msg_RoleChgFwd
        State_Msg_Default_Handler,  // Msg_RoleChgAck
        State_Msg_Default_Handler,  // Msg_RecvFalse
        State_Msg_Default_Handler,  // Cmd_Rng
        State_Msg_Default_Handler,  // Cmd_SendData
        State_Msg_Default_Handler,  // Msg_StateRpt
        State_Msg_Default_Handler,  // Msg_Alarm
        State_Msg_Default_Handler,  // Msg_CfgResult
        State_Msg_Default_Handler,  // Msg_DataRpt
        state_synfalse_handle_CmdRoleChg,  // Cmd_RoleChg
        State_Msg_Default_Handler,  // Cmd_SlotChg
        State_Msg_Default_Handler,  // Cmd_RebuildNet
        state_synfalse_handle_SetParam,  // Cmd_SetParam
        State_Msg_Default_Handler // Msg_TmrTimeout
    },
    /************************ 行2: SYN_TRUE_CON_FALSE 已同步，未连接 ************************/
    {

    },
    /************************ 行3: SYN_TRUE_CON_TRUE 已同步，已连接 ************************/
    {

    },
    /************************ 行4: SYN_TRUE_NEW_NODE 已同步，新节点 ************************/
    {

    },
    /************************ 行5: SYN_TRUE_CONNECTING 已同步，入网中 ************************/
    {
        State_Msg_Default_Handler,  // Msg_TsIrp
        State_Msg_Default_Handler,  // Msg_RngRst
        state_syntrueconnecting_handle_TsSeqNum,  // Msg_TsSeqNum
        state_syntrueconnecting_handle_ts0,  // Msg_Ts0
        state_syntrueconnecting_handle_ts1,  // Msg_Ts1
        state_syntrueconnecting_handle_MsgRoleChg,  // Msg_RoleChg
        state_syntrueconnecting_handle_AutoMode,  // Msg_AutoMode
        State_Msg_Default_Handler,  // Msg_SlotChg
        State_Msg_Default_Handler,  // Msg_SlotChgfail
        state_syntrueconnecting_handle_NeighborTbl,  // Msg_NeighborTbl
        state_syntrueconnecting_handle_Position,  // Msg_Position
        State_Msg_Default_Handler,  // Msg_Join
        State_Msg_Default_Handler,  // Msg_JoinResult
        state_syntrueconnecting_handle_LeaveNet,  // Msg_LeaveNet
        State_Msg_Default_Handler,  // Msg_RoleChgFwd
        State_Msg_Default_Handler,  // Msg_RoleChgAck
        State_Msg_Default_Handler,  // Msg_RecvFalse
        State_Msg_Default_Handler,  // Cmd_Rng
        State_Msg_Default_Handler,  // Cmd_SendData
        State_Msg_Default_Handler,  // Msg_StateRpt
        State_Msg_Default_Handler,  // Msg_Alarm
        State_Msg_Default_Handler,  // Msg_CfgResult
        State_Msg_Default_Handler,  // Msg_DataRpt
        state_syntrueconnecting_handle_CmdRoleChg,  // Cmd_RoleChg
        State_Msg_Default_Handler,  // Cmd_SlotChg
        State_Msg_Default_Handler,  // Cmd_RebuildNet
        state_syntrueconnecting_handle_SetParam,  // Cmd_SetParam
        state_syntrueconnecting_handle_TmrTimeout // Msg_TmrTimeout
    },
    /************************ 行6: SYN_TRUE_IDEN_CHANGING 已同步，升降级 ************************/
    {

    }

}; 


/**
 * @brief 状态机线程主函数
 */
void *thread_statemachine_main(void *arg) {

    printf("状态机线程启动\n");
    statemachine_thread_running = true;
    State_Msg_Handler_Func handler_func = NULL;
    Node_State_E new_node_state = NODE_ON;
    NetMsg_S msg;

    while (statemachine_thread_running)
    {
        // 阻塞式读取消息队列，无消息则休眠，有消息则唤醒
        if (msg_queue_pop(&msg, local_thread) != 0)
        {
            continue;
        }
        printf("[状态机] 收到消息: %d\n", msg.msg_type);

        // 严格边界校验，防止数组越界
        if (local_node.node_state >= NODE_STATE_MAX_CNT || msg.msg_type >= MSG_TYPE_MAX_CNT)
        {
            continue;
        }
        printf("[状态机] 当前状态: %d\n", local_node.node_state);

        // 查表获取对应的消息处理函数
        handler_func = state_msg_handler_table[local_node.node_state][msg.msg_type];
        if (NULL == handler_func)
        {
            printf("[状态机][FALSE] 未定义消息处理函数: %d\n", msg.msg_type);
            handler_func = State_Msg_Default_Handler;
        }

        // 执行处理函数，获取新状态
        new_node_state = handler_func(&msg);

        // 状态更新：唯二修改全局状态的位置，杜绝状态错乱
        if (new_node_state != local_node.node_state && new_node_state < NODE_STATE_MAX_CNT)
        {
            local_node.node_state = new_node_state;
            printf("[状态机] 状态切换: %d\n", local_node.node_state);
        }
    }

    

    printf("[状态机] 退出！\n");
    pthread_exit(NULL);
    return NULL;
}

/**
 * @brief  状态机初始化：创建状态机线程，初始化资源
 * @return int: 0:成功，-1:失败
 */
int statemachine_init(void)
{
    pthread_attr_t attr;
    // 初始化本节点
    local_node.node_id = LOCAL_NODE_ID;
    local_node.current_identity = NEWNODE;
    local_node.node_state = NODE_ON;
    local_node.is_connected = FALSE;
    local_node.is_synchronized = FALSE;
    local_node.is_active = TRUE;
    local_node.frame_num = 0;
    local_node.timeslot_num = 0;
    local_node.network_type = 0;
    memset(&local_node.timeslot_tab, 0, sizeof(TimeSlot_Tab_S));
    local_node.timeslot_tab.network_type = 0; 
    memset(&local_node.subnet_ts_tab, 0, sizeof(TimeSlot_Tab_S));
    local_node.subnet_ts_tab.network_type = 1; 
    memset(&local_node.neighbor_tab, 0, sizeof(local_node.neighbor_tab));

    if(local_node.node_id == 0x01){
        // 主节点初始化，状态切换为SYN_TRUE_CON_TRUE
        local_node.current_identity = MX;
        local_node.node_state = SYN_TRUE_CON_TRUE;
        local_node.is_connected = TRUE;
        local_node.is_synchronized = TRUE;

        // 创建初始化定时器
        Tmr_CtrlReq_S req = {TMR_OP_START, TMR_INIT, 0, TMR_INIT_TIMEOUT_MS}; // 初始化定时器时间待定
        tmr_ctrl_request(&req);
    }
    else{
        // 从节点初始化，状态切换为SYN_FALSE
        local_node.node_state = SYN_FALSE;
    }

    // 创建状态机线程
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    if(pthread_create(&statemachine_tid, &attr, thread_statemachine_main, NULL) != 0)
    {
        printf("[状态机][FALSE] 创建线程失败！\n");
        return -1;
    }
    pthread_attr_destroy(&attr);

    return 0;
}

/**
 * @brief  状态机模块销毁：释放资源
 */
void statemachine_destroy(void)
{
    statemachine_thread_running = false;
    
    // 发送一个空消息到消息队列，唤醒可能阻塞的线程
    NetMsg_S wakeup_msg;
    memset(&wakeup_msg, 0, sizeof(NetMsg_S));
    wakeup_msg.msg_src = MSG_SRC_NONE;
    wakeup_msg.msg_dst = STATE_MACHINE_THREAD;
    wakeup_msg.msg_type = Msg_TsIrp;
    wakeup_msg.data_len = 0;
    msg_queue_push(&wakeup_msg);
    
    // 等待线程结束
    usleep(200000);
}

/************************ 状态机消息处理函数 ************************/

/**
 * @brief 状态机默认消息处理函数
 */
static Node_State_E State_Msg_Default_Handler(const NetMsg_S *msg)
{
    // 无需业务逻辑，直接返回当前状态
    return local_node.node_state;
}

/************************ SYN_FALSE 未同步 ************************/
/**
 * @brief 处理SYN_FALSE状态下的TsSeqNum消息
 */
static Node_State_E state_synfalse_handle_TsSeqNum(const NetMsg_S *msg)
{
    if (msg -> data_len != sizeof(Msg_TsSeqNum_S))
    { // 数据长度检验
        printf("[状态机][FALSE]SYN_FALSE TsSeqNum 数据长度错误！\n");
        return local_node.node_state;
    }

    Msg_TsSeqNum_S ts_seqnum;
    memcpy(&ts_seqnum, msg->data_buf, sizeof(Msg_TsSeqNum_S));
    local_node.timeslot_num = ts_seqnum.timeslot_num; // 更新时隙编号
    printf("[状态机][TRUE]SYN_FALSE TsSeqNum 时隙编号更新为: %d\n", local_node.timeslot_num);

    return SYN_FALSE; 
}

/**
 * @brief 处理SYN_FALSE状态下的ts0消息
 */
 static Node_State_E state_synfalse_handle_ts0(const NetMsg_S *msg)
{
    if (msg -> data_len != sizeof(Msg_Ts0_S))
    { // 数据长度检验
        printf("[状态机][FALSE]SYN_FALSE ts0 数据长度错误！\n");
        return local_node.node_state;
    }
    Tmr_CtrlReq_S req = {TMR_OP_START, TMR_SYNC_LOST, LOCAL_NODE_ID, TMR_SYNC_LOST_TIMEOUT_MS}; // 启动失同步定时器
    if(tmr_ctrl_request(&req) == -1){ // 启动失同步定时器失败
        printf("[状态机][FALSE]SYN_FALSE ts0 定时器表已满！\n");
        return local_node.node_state;
    }

    // 更新本地时隙分配表
    msg_ts_parsing(msg, &local_node); 

    // tab = send_ts_filt(&local_node.timeslot_tab, LOCAL_NODE_ID);
        
    if (is_ts_allocated(&local_node.timeslot_tab) == -1) {
        printf("[状态机][FALSE]SYN_FALSE ts0 无本节点时隙分配！\n");
        return SYN_TRUE_CONNECTING;
    } 
    else {
        Msg_Join_S join_msg = {0}; 
        NetMsg_S netmsg = {STATE_MACHINE_THREAD, DATA_SEND_THREAD, Msg_Join, sizeof(Msg_Join_S), {0}};
        memcpy(netmsg.data_buf, &join_msg, sizeof(Msg_Join_S));
        msg_queue_push(&netmsg); // 发送入网申请消息给数据发送线程

        return SYN_TRUE_CONNECTING;
    }
}

/**
 * @brief 处理SYN_FALSE状态下的RoleChg消息
 */
static Node_State_E state_synfalse_handle_CmdRoleChg(const NetMsg_S *msg)
{ 
    if (msg -> data_len != sizeof(Cmd_RoleChg_S))
    { // 数据长度检验
        printf("[状态机][FALSE]SYN_FALSE CmdRoleChg 数据长度错误！\n");
        return local_node.node_state;
    }
    Cmd_RoleChg_S role_chg_msg;
    memcpy(&role_chg_msg, msg->data_buf, sizeof(Cmd_RoleChg_S));

    if(role_chg_msg.node_id != LOCAL_NODE_ID){
        printf("[状态机][FALSE]SYN_FALSE CmdRoleChg 本节点非目标节点！\n");
        return local_node.node_state;
    }
    else if(role_chg_msg.role == local_node.current_identity){
        printf("[状态机][FALSE]SYN_FALSE CmdRoleChg 目标身份与当前身份相同！\n");
        return local_node.node_state;
    }

    Msg_StateRpt_S state_rpt_msg = {SYN_FALSE, SYN_FALSE, LOCAL_NODE_ID};
    NetMsg_S netmsg = {STATE_MACHINE_THREAD, MASTER_CTRL_THREAD, Msg_StateRpt, sizeof(Msg_StateRpt_S), {0}};
    memcpy(netmsg.data_buf, &state_rpt_msg, sizeof(Msg_StateRpt_S));
    msg_queue_push(&netmsg); // 发送状态反馈消息给总控线程

    Msg_Alarm_S alarm_msg = {0, LOCAL_NODE_ID, 0, 0};
    if(role_chg_msg.role > local_node.current_identity){
        alarm_msg.alarm_type = ALARM_TYPE_ROLE_DOWN_FAIL;
    }
    else if(role_chg_msg.role < local_node.current_identity){
        alarm_msg.alarm_type = ALARM_TYPE_ROLE_UP_FAIL;
    }

    NetMsg_S alarm_netmsg = {STATE_MACHINE_THREAD, MASTER_CTRL_THREAD, Msg_Alarm, sizeof(Msg_Alarm_S), {0}};
    memcpy(alarm_netmsg.data_buf, &alarm_msg, sizeof(Msg_Alarm_S));
    msg_queue_push(&alarm_netmsg); // 发送警报消息给总控线程
    
    return SYN_FALSE; 
}

/**
 * @brief 处理SYN_FALSE状态下的SetParam消息
 */
static Node_State_E state_synfalse_handle_SetParam(const NetMsg_S *msg)
{ 
    return local_node.node_state; 
}

/************************ SYN_TRUE_CONNECTING 已同步，入网中 ************************/
/**
 * @brief 处理SYN_TRUE_CONNECTING状态下的TsSeqNum消息
 */
static Node_State_E state_syntrueconnecting_handle_TsSeqNum(const NetMsg_S *msg)
{
    if (msg -> data_len != sizeof(Msg_TsSeqNum_S))
    { // 数据长度检验
        printf("[状态机][FALSE]SYN_TRUE_CONNECTING TsSeqNum 数据长度错误！\n");
        return local_node.node_state;
    }
    Msg_TsSeqNum_S ts_seqnum;
    memcpy(&ts_seqnum, msg->data_buf, sizeof(Msg_TsSeqNum_S));
    local_node.timeslot_num = ts_seqnum.timeslot_num; // 更新时隙编号

    if(is_send_ts(local_node) == 0x00){ // 本节点无发送时隙
        printf("[状态机][FALSE]SYN_TRUE_CONNECTING TsSeqNum 暂无本节点时隙分配！\n");
    }
    return SYN_TRUE_CONNECTING;
}

/**
 * @brief 处理SYN_TRUE_CONNECTING状态下的ts0消息
 */
static Node_State_E state_syntrueconnecting_handle_ts0(const NetMsg_S *msg)
{   
    if(msg -> data_len != sizeof(Msg_Ts0_S)){ // 数据长度检验
        printf("[状态机][FALSE]SYN_TRUE_CONNECTING ts0 数据长度错误！\n");
        return local_node.node_state;
    }

    Tmr_CtrlReq_S req0 = {TMR_OP_RESET, TMR_SYNC_LOST, LOCAL_NODE_ID, TMR_SYNC_LOST_TIMEOUT_MS}; // 重置失同步定时器
    if(tmr_ctrl_request(&req0) == -1){ // 重置失同步定时器失败
        Tmr_CtrlReq_S req1 = {TMR_OP_START, TMR_SYNC_LOST, LOCAL_NODE_ID, TMR_SYNC_LOST_TIMEOUT_MS}; // 启动失同步定时器
        if(tmr_ctrl_request(&req1) == -1){ // 启动失同步定时器失败
            printf("[状态机][FALSE]SYN_TRUE_CONNECTING ts0 定时器表已满！\n");
            return local_node.node_state;
        }
    }

    msg_ts_parsing(msg, &local_node); // 更新本地时隙分配表

    return SYN_TRUE_CONNECTING;
}

/**
 * @brief 处理SYN_TRUE_CONNECTING状态下的ts1消息
 */
static Node_State_E state_syntrueconnecting_handle_ts1(const NetMsg_S *msg)
{
    if(msg -> data_len != sizeof(Msg_Ts1_S)){ // 数据长度检验
        printf("[状态机][FALSE]SYN_TRUE_CONNECTING ts1 数据长度错误！\n");
        return local_node.node_state;
    }

    msg_ts_parsing(msg, &local_node); // 更新本地时隙分配表
    // local_node.send_ts_tab = send_ts_filt(&local_node.timeslot_tab, LOCAL_NODE_ID); // 更新本地发送时隙分配表

    if(local_node.is_connected == FALSE) { // 未入网
        Msg_Join_S join_msg;
        NetMsg_S msg = {STATE_MACHINE_THREAD, DATA_SEND_THREAD, Msg_Join, sizeof(Msg_Join_S), {0}}; 
        
        if (is_ts_allocated(&local_node.timeslot_tab) == -1) { // 无发送时隙分配
            join_msg.buffer_type = 0;
            memcpy(msg.data_buf, &join_msg, sizeof(Msg_Join_S));
            msg_queue_push(&msg); // 发送入网申请消息给数据发送线程

            return SYN_TRUE_NEW_NODE;
        } 
        else { // 有发送时隙分配
            join_msg.buffer_type = 1;
            memcpy(msg.data_buf, &join_msg, sizeof(Msg_Join_S));
            msg_queue_push(&msg); // 发送入网申请消息给数据发送线程

            return SYN_TRUE_CONNECTING;
        }
    }
    else { // 已入网
        Msg_StateRpt_S state_rpt = {0};
        NetMsg_S msg = {STATE_MACHINE_THREAD, DATA_SEND_THREAD, Msg_StateRpt, sizeof(Msg_StateRpt_S), {0}};
        
        if(local_node.current_identity = ZJ) { 
            //根据小网时隙分配表判断是否为传输时隙

        }

        state_rpt.pre_state = SYN_TRUE_CONNECTING;
        state_rpt.post_state = SYN_TRUE_CON_TRUE;
        state_rpt.node_id = LOCAL_NODE_ID;
        memcpy(msg.data_buf, &state_rpt, sizeof(Msg_StateRpt_S));
        msg_queue_push(&msg); // 发送状态反馈消息给总控线程

        return SYN_TRUE_CON_TRUE;
    }
}
/**
 * @brief 处理SYN_TRUE_CONNECTING状态下的NeighborTbl消息
 */
static Node_State_E state_syntrueconnecting_handle_NeighborTbl(const NetMsg_S *msg) {
    if(msg -> data_len != sizeof(Msg_NeighborTbl_S)){ // 数据长度检验
        printf("[状态机][FALSE]SYN_TRUE_CONNECTING NeighborTbl 数据长度错误！\n");
        return local_node.node_state;
    }

    Msg_NeighborTbl_S neighbor_tbl = {0};
    memcpy(&neighbor_tbl, msg -> data_buf, sizeof(Msg_NeighborTbl_S));
    uint8_t sender_node_id = neighbor_tbl.sender_node_id; // 获取发送节点ID

    Tmr_CtrlReq_S req = {TMR_OP_RESET, TMR_HEARTBEAT, sender_node_id, TMR_HEARTBEAT_TIMEOUT_MS}; // 重置心跳定时器
    if(tmr_ctrl_request(&req) == -1){ // 重置心跳定时器失败
        Tmr_CtrlReq_S req1 = {TMR_OP_START, TMR_HEARTBEAT, sender_node_id, TMR_HEARTBEAT_TIMEOUT_MS}; // 启动心跳定时器
        if(tmr_ctrl_request(&req1) == -1){ // 启动失同步定时器失败
            printf("[状态机][FALSE]SYN_TRUE_CONNECTING NeighborTbl 定时器表已满！\n");
        }
    }

    upd_neighbor_tbl(local_node.neighbor_tab, sender_node_id, 1); // 更新邻居表

    NetMsg_S net_msg = {STATE_MACHINE_THREAD, MASTER_CTRL_THREAD, Msg_DataRpt, sizeof(Msg_DataRpt_S), {0}};
    Msg_DataRpt_S data_rpt = {0};
    memcpy(net_msg.data_buf, &data_rpt, sizeof(Msg_DataRpt_S));
    msg_queue_push(&net_msg); // 发送数据上报消息给总控线程
    
    return SYN_TRUE_CONNECTING;
}
/**
 * @brief 处理SYN_TRUE_CONNECTING状态下的Position消息
 */
static Node_State_E state_syntrueconnecting_handle_Position(const NetMsg_S *msg) {
    if(msg -> data_len != sizeof(Msg_Position_S)){ // 数据长度检验
        printf("[状态机][FALSE]SYN_TRUE_CONNECTING Position 数据长度错误！\n");
        return local_node.node_state;
    }

    Msg_Position_S position = {0};
    memcpy(&position, msg -> data_buf, sizeof(Msg_Position_S));
    uint8_t sender_node_id = position.sender_node_id; // 获取发送节点ID

    Tmr_CtrlReq_S req = {TMR_OP_RESET, TMR_HEARTBEAT, sender_node_id, TMR_HEARTBEAT_TIMEOUT_MS}; // 重置心跳定时器
    if(tmr_ctrl_request(&req) == -1){ // 重置心跳定时器失败
        Tmr_CtrlReq_S req1 = {TMR_OP_START, TMR_HEARTBEAT, sender_node_id, TMR_HEARTBEAT_TIMEOUT_MS}; // 启动心跳定时器
        if(tmr_ctrl_request(&req1) == -1){ // 启动失同步定时器失败
            printf("[状态机][FALSE]SYN_TRUE_CONNECTING Position 定时器表已满！\n");
        }
    }

    upd_neighbor_tbl(local_node.neighbor_tab, sender_node_id, 1); // 更新邻居表

    NetMsg_S net_msg = {STATE_MACHINE_THREAD, MASTER_CTRL_THREAD, Msg_DataRpt, sizeof(Msg_DataRpt_S), {0}};
    Msg_DataRpt_S data_rpt = {0};
    memcpy(net_msg.data_buf, &data_rpt, sizeof(Msg_DataRpt_S));
    msg_queue_push(&net_msg); // 发送数据上报消息给总控线程
    
    return SYN_TRUE_CONNECTING;
}
/**
 * @brief 处理SYN_TRUE_CONNECTING状态下的AutoMode消息
 */
static Node_State_E state_syntrueconnecting_handle_AutoMode(const NetMsg_S *msg) {
    if(msg -> data_len != sizeof(Msg_AutoMode_S)){ // 数据长度检验
        printf("[状态机][FALSE]SYN_TRUE_CONNECTING AutoMode 数据长度错误！\n");
        return local_node.node_state;
    }

    NetMsg_S net_msg = {STATE_MACHINE_THREAD, MASTER_CTRL_THREAD, Msg_DataRpt, sizeof(Msg_DataRpt_S), {0}};
    Msg_DataRpt_S data_rpt = {0};
    memcpy(net_msg.data_buf, &data_rpt, sizeof(Msg_DataRpt_S));
    msg_queue_push(&net_msg); // 发送数据上报消息给总控线程
    
    return SYN_TRUE_CONNECTING;
}
/**
 * @brief 处理SYN_TRUE_CONNECTING状态下的RoleChg消息
 */
static Node_State_E state_syntrueconnecting_handle_MsgRoleChg(const NetMsg_S *msg) {
    if(msg -> data_len != sizeof(Msg_RoleChg_S)){ // 数据长度检验
        printf("[状态机][FALSE]SYN_TRUE_CONNECTING RoleChg 数据长度错误！\n");
        return local_node.node_state;
    }

    Msg_RoleChg_S role_chg = {0};
    memcpy(&role_chg, msg -> data_buf, sizeof(Msg_RoleChg_S));
    uint8_t sender_node_id = role_chg.sender_node_id; // 获取发送节点ID

    Tmr_CtrlReq_S req = {TMR_OP_RESET, TMR_HEARTBEAT, sender_node_id, TMR_HEARTBEAT_TIMEOUT_MS}; // 重置心跳定时器
    if(tmr_ctrl_request(&req) == -1){ // 重置心跳定时器失败
        Tmr_CtrlReq_S req1 = {TMR_OP_START, TMR_HEARTBEAT, sender_node_id, TMR_HEARTBEAT_TIMEOUT_MS}; // 启动心跳定时器
        if(tmr_ctrl_request(&req1) == -1){ // 启动失同步定时器失败
            printf("[状态机][FALSE]SYN_TRUE_CONNECTING Position 定时器表已满！\n");
        }
    }

    upd_neighbor_tbl(local_node.neighbor_tab, sender_node_id, 1); // 更新邻居表

    return SYN_TRUE_CONNECTING;
}
/**
 * @brief 处理SYN_TRUE_CONNECTING状态下的LeaveNet消息
 */
static Node_State_E state_syntrueconnecting_handle_LeaveNet(const NetMsg_S *msg) {
    if(msg -> data_len != sizeof(Msg_LeaveNet_S)){ // 数据长度检验
        printf("[状态机][FALSE]SYN_TRUE_CONNECTING LeaveNet 数据长度错误！\n");
        return local_node.node_state;
    }

    Msg_LeaveNet_S leave_net = {0};
    memcpy(&leave_net, msg -> data_buf, sizeof(Msg_LeaveNet_S));
    uint8_t sender_node_id = leave_net.target_node_id; // 获取发送节点ID

    Tmr_CtrlReq_S req = {TMR_OP_RESET, TMR_HEARTBEAT, sender_node_id, TMR_HEARTBEAT_TIMEOUT_MS}; // 重置心跳定时器
    if(tmr_ctrl_request(&req) == -1){ // 重置心跳定时器失败
        Tmr_CtrlReq_S req1 = {TMR_OP_START, TMR_HEARTBEAT, sender_node_id, TMR_HEARTBEAT_TIMEOUT_MS}; // 启动心跳定时器
        if(tmr_ctrl_request(&req1) == -1){ // 启动失同步定时器失败
            printf("[状态机][FALSE]SYN_TRUE_CONNECTING Position 定时器表已满！\n");
        }
    }

    upd_neighbor_tbl(local_node.neighbor_tab, sender_node_id, 1); // 更新邻居表

    return SYN_TRUE_CONNECTING;
}
/**
 * @brief 处理SYN_TRUE_CONNECTING状态下的SetParam消息
 */
static Node_State_E state_syntrueconnecting_handle_SetParam(const NetMsg_S *msg) {
    return local_node.node_state;
}
/**
 * @brief 处理SYN_TRUE_CONNECTING状态下的CmdRoleChg消息
 */
static Node_State_E state_syntrueconnecting_handle_CmdRoleChg(const NetMsg_S *msg) {
    if(msg -> data_len != sizeof(Cmd_RoleChg_S)){ // 数据长度检验
        printf("[状态机][FALSE]SYN_TRUE_CONNECTING CmdRoleChg 数据长度错误！\n");
        return local_node.node_state;
    }

    NetMsg_S net_msg = {STATE_MACHINE_THREAD, MASTER_CTRL_THREAD, Msg_DataRpt, sizeof(Msg_DataRpt_S), {0}};
    Msg_DataRpt_S data_rpt = {0};
    memcpy(net_msg.data_buf, &data_rpt, sizeof(Msg_DataRpt_S));
    msg_queue_push(&net_msg); // 发送数据上报消息给总控线程
    
    return SYN_TRUE_CONNECTING;
}
/**
 * @brief 处理SYN_TRUE_CONNECTING状态下的TmrTimeout消息
 */
static Node_State_E state_syntrueconnecting_handle_TmrTimeout(const NetMsg_S *msg) {
    if(msg -> data_len != sizeof(Msg_TmrTimeout_S)){ // 数据长度检验
        printf("[状态机][FALSE]SYN_TRUE_CONNECTING TmrTimeout 数据长度错误！\n");
        return local_node.node_state;
    }

    Msg_TmrTimeout_S timeout_msg = {0};
    memcpy(&timeout_msg, msg -> data_buf, sizeof(Msg_TmrTimeout_S));

    timeout_handle(&timeout_msg, &local_node); // 处理超时消息

    return SYN_TRUE_CONNECTING;
}

/************************ SYN_TRUE_CON_TRUE 已同步，已入网 ************************/
static Node_State_E state_syntruecontrue_handle_TsSeqNum(const NetMsg_S *msg)
{
    if(msg -> data_len != sizeof(Msg_TsSeqNum_S)){ // 数据长度检验
        printf("[状态机][FALSE]SYN_TRUE_CON_TRUE TsSeqNum 数据长度错误！\n");
        return local_node.node_state;
    }
}
static Node_State_E state_syntruecontrue_handle_Join(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_ts0(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_ts1(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_RoleChg(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_AutoMode(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_CmdRoleChg(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_NeighborTbl(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_Position(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_LeaveNet(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_SetParam(const NetMsg_S *msg);
static Node_State_E state_syntruecontrue_handle_TmrTimeout(const NetMsg_S *msg);