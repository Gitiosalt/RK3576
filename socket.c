#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <stdint.h>
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <sys/msg.h>
#include <fcntl.h>
#include <termios.h>

// -------------------------- Socket 配置项 --------------------------
#define LISTEN_PORT    8889           // 监听端口（与PC端一致）
#define BUFFER_SIZE    1024           // 缓冲区大小
#define MAX_CONNECT    5              // 最大等待连接数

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

// ===================== 全局配置 =====================
#define MSG_FILE "./msg_queue.key"
#define STATE_MSG_FILE "./state_queue.key"  // 状态机消息队列KEY
#define EXIT_SIGNAL SIGINT
#define PAYLOAD_MAX_LEN 1024
#define QUEUE_MAX_SIZE 10

// 消息类型
#define MSG_TYPE_INTERRUPT  1
#define MSG_TYPE_SERVER_DATA 2
#define MSG_TYPE_CLIENT_FORWARD 3
#define MSG_TYPE_STATE_CHANGE 4  // 新增：状态切换消息类型

// 解析数据队列
typedef struct {
    char data[PAYLOAD_MAX_LEN];
    int valid;
} ParseQueueItem;

// 全局变量
volatile sig_atomic_t g_exit_flag = 0;
int g_msqid = -1;
int g_state_msqid = -1;  // 新增：状态机消息队列ID
volatile int g_interrupt_triggered = 0;
volatile int g_interrupt_count = 0;

// 同步对象
pthread_mutex_t g_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t g_queue_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t g_state_mutex = PTHREAD_MUTEX_INITIALIZER; // 状态机保护锁
pthread_cond_t g_cond = PTHREAD_COND_INITIALIZER;
pthread_cond_t g_queue_cond = PTHREAD_COND_INITIALIZER;

// 解析队列
ParseQueueItem g_parse_queue[QUEUE_MAX_SIZE] = {0};
int g_queue_head = 0;
int g_queue_tail = 0;

// 消息结构体（保留原有）
typedef struct {
    long mtype;
    char data[PAYLOAD_MAX_LEN];
} MsgData_t;

// 状态机枚举（更新为业务状态）
typedef enum {
    STATE_IDLE,        // 初始空闲
    STATE1,            // 网络启动状态
    STATE2,            // 自主运行状态
    STATE3,            // MX模式状态
    STATE4,            // 替换链状态
    STATE5             // 基座设置状态
} ProtoState_t;

// 新增：状态切换消息结构体（与原有MsgData_t兼容）
typedef struct {
    long mtype;          // 固定为MSG_TYPE_STATE_CHANGE
    ProtoState_t new_state; // 目标状态
} StateChangeMsg_t;

volatile ProtoState_t g_current_state = STATE_IDLE; // 当前状态机状态

// -------------------------- 数据帧格式 --------------------------
#pragma pack(push, 1)
typedef struct {
    uint16_t data_len;  // 数据体长度（仅数据体，不含指令码）
    uint8_t  cmd_code;  // 指令码
    uint8_t  data_body[]; // 柔性数组：数据体
} DataFrame;
#pragma pack(pop)

// -------------------------- 工具函数 --------------------------
// 发送数据帧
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

    ssize_t total_sent = 0;
    while (total_sent < frame_total_len && !g_exit_flag) {
        ssize_t sent = send(sockfd, frame_buf + total_sent, frame_total_len - total_sent, 0);
        if (sent == -1) {
            perror("send frame failed");
            free(frame_buf);
            return -3;
        }
        total_sent += sent;
    }

    printf("[发送帧] 指令码:0x%02X, 数据体长度:%d字节, 总长度:%zd字节\n", 
           cmd, body_len, frame_total_len);
    free(frame_buf);
    return 0;
}

// 接收数据帧
int recv_data_frame(int sockfd, uint8_t* out_cmd, uint16_t* out_body_len, uint8_t* out_body, size_t max_body_len) {
    if (sockfd < 0 || out_cmd == NULL || out_body_len == NULL) {
        fprintf(stderr, "参数无效\n");
        return -1;
    }

    uint8_t header_buf[3] = {0};
    ssize_t recv_len = recv(sockfd, header_buf, sizeof(header_buf), 0);
    if (recv_len == -1) {
        perror("recv header failed");
        return -2;
    } else if (recv_len == 0) {
        printf("PC端已断开连接\n");
        return 0;
    } else if (recv_len != 3) {
        fprintf(stderr, "帧头接收不完整（预期3字节，实际%d字节）\n", recv_len);
        return -3;
    }

    uint16_t net_body_len = 0;
    memcpy(&net_body_len, header_buf, sizeof(uint16_t));
    *out_body_len = ntohs(net_body_len);
    *out_cmd = header_buf[2];

    if (*out_body_len > 0) {
        if (*out_body_len > max_body_len) {
            fprintf(stderr, "数据体过长（接收：%d字节，缓冲区最大：%zd字节）\n", *out_body_len, max_body_len);
            return -4;
        }
        recv_len = recv(sockfd, out_body, *out_body_len, 0);
        if (recv_len == -1) {
            perror("recv body failed");
            return -5;
        } else if (recv_len != *out_body_len) {
            fprintf(stderr, "数据体接收不完整（预期：%d字节，实际：%zd字节）\n", *out_body_len, recv_len);
            return -6;
        }
    }

    printf("[接收帧] 指令码:0x%02X, 数据体长度:%d字节\n", *out_cmd, *out_body_len);
    return 1;
}

// 初始化服务器Socket
int init_server_socket(int* server_fd) {
    *server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (*server_fd == -1) {
        perror("socket create failed");
        return -1;
    }

    int opt = 1;
    if (setsockopt(*server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) == -1) {
        perror("setsockopt SO_REUSEADDR failed");
        close(*server_fd);
        return -2;
    }

    struct sockaddr_in server_addr = {0};
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(LISTEN_PORT);

    if (bind(*server_fd, (struct sockaddr*)&server_addr, sizeof(server_addr)) == -1) {
        perror("bind failed");
        close(*server_fd);
        return -3;
    }

    if (listen(*server_fd, MAX_CONNECT) == -1) {
        perror("listen failed");
        close(*server_fd);
        return -4;
    }

    printf("ARM服务器初始化完成，监听端口：%d\n", LISTEN_PORT);
    return 0;
}

// 修改状态机状态（线程安全，保留原有逻辑）
void set_proto_state(ProtoState_t new_state) {
    pthread_mutex_lock(&g_state_mutex);
    if (g_current_state != new_state) {
        printf("[状态机] 状态切换：%d → %d (%s)\n", g_current_state, new_state,
               new_state == STATE_IDLE ? "IDLE" :
               new_state == STATE1 ? "STATE1(网络启动)" :
               new_state == STATE2 ? "STATE2(自主运行)" :
               new_state == STATE3 ? "STATE3(MX模式)" :
               new_state == STATE4 ? "STATE4(替换链)" : "STATE5(基座设置)");
        g_current_state = new_state;
    }
    pthread_mutex_unlock(&g_state_mutex);
}

// 新增：Socket线程发送状态切换消息到消息队列
int send_state_change_msg(ProtoState_t new_state) {
    if (g_state_msqid == -1) {
        fprintf(stderr, "状态机消息队列未初始化\n");
        return -1;
    }

    StateChangeMsg_t state_msg;
    state_msg.mtype = MSG_TYPE_STATE_CHANGE;
    state_msg.new_state = new_state;

    // 发送状态切换消息（非阻塞）
    int ret = msgsnd(g_state_msqid, &state_msg, sizeof(ProtoState_t), IPC_NOWAIT);
    if (ret == -1) {
        perror("[Socket线程] 发送状态切换消息失败");
        return -2;
    }
    printf("[Socket线程] 发送状态切换消息：%d\n", new_state);
    return 0;
}

// 处理PC指令
void handle_pc_command(int client_fd, uint8_t cmd, uint16_t body_len, uint8_t* body) {
    switch(cmd) {
        // PC→MX 指令：发送状态切换消息到队列
        case CMD_NETWORK_START:
            send_state_change_msg(STATE1); // 替换原set_proto_state
            // 响应：发送大网时隙指令
            send_data_frame(client_fd, CMD_BIG_NET_SLOT, 1, (uint8_t[]){"1"});
            break;
        case CMD_NETWORK_AUTO_RUN:
            send_state_change_msg(STATE2); // 替换原set_proto_state
            // 响应：发送小网遥测数据
            send_data_frame(client_fd, CMD_SMALL_NET_MSG, 5, (uint8_t[]){"data1"});
            break;
        case CMD_MX_MODE:
            send_state_change_msg(STATE3); // 替换原set_proto_state
            // 响应：发送接收数据指令
            send_data_frame(client_fd, CMD_RECV_DATA, 3, (uint8_t[]){"ok"});
            break;
        case CMD_REPLACE_CHAIN:
            send_state_change_msg(STATE4); // 替换原set_proto_state
            // 响应：控制网络指示
            send_data_frame(client_fd, CMD_CONTROL_NET_IND, 2, (uint8_t[]){"01"});
            break;
        case CMD_BASE_SET:
            send_state_change_msg(STATE5); // 替换原set_proto_state
            // 响应：失去控制指示
            send_data_frame(client_fd, CMD_LOSECONTROL_IND, 2, (uint8_t[]){"02"});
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

// 处理与PC的通信（断开连接时也通过消息队列恢复空闲）
int handle_pc_connection(int client_fd) {
    uint8_t recv_cmd;
    uint16_t recv_body_len;
    uint8_t recv_body[BUFFER_SIZE] = {0};

    while(!g_exit_flag) {
        // 持续接收PC指令
        int ret = recv_data_frame(client_fd, &recv_cmd, &recv_body_len, recv_body, BUFFER_SIZE);
        if (ret <= 0) {
            if(ret == 0) printf("PC断开连接\n");
            else fprintf(stderr, "接收指令失败，错误码：%d\n", ret);
            break;
        }

        // 处理指令（发送状态切换消息）
        handle_pc_command(client_fd, recv_cmd, recv_body_len, recv_body);
    }

    // 断开连接后发送空闲状态消息
    send_state_change_msg(STATE_IDLE);
    return 0;
}

// ===================== Socket 服务端子线程 =====================
void* socket_server_thread(void* arg) {
    int server_fd, client_fd;
    struct sockaddr_in client_addr;
    socklen_t client_addr_len = sizeof(client_addr);

    // 初始化Socket
    if (init_server_socket(&server_fd) != 0) {
        fprintf(stderr, "Socket服务器初始化失败，线程退出\n");
        pthread_exit(NULL);
    }

    printf("Socket线程：等待PC端连接...\n");
    while (!g_exit_flag) {
        // 设置为非阻塞accept
        int flags = fcntl(server_fd, F_GETFL, 0);
        fcntl(server_fd, F_SETFL, flags | O_NONBLOCK);
        
        client_fd = accept(server_fd, (struct sockaddr*)&client_addr, &client_addr_len);
        if (client_fd == -1) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                usleep(100000);
                continue;
            } else {
                perror("accept failed");
                continue;
            }
        }

        // 恢复阻塞模式
        fcntl(client_fd, F_SETFL, flags & ~O_NONBLOCK);

        printf("\n=====================================\n");
        printf("Socket线程：PC端 %s:%d 已连接\n", 
               inet_ntoa(client_addr.sin_addr), 
               ntohs(client_addr.sin_port));

        // 处理通信
        handle_pc_connection(client_fd);

        close(client_fd);
        printf("Socket线程：已断开与PC的连接\n");
        printf("=====================================\n");
        printf("Socket线程：等待下一个PC连接...\n");
    }

    close(server_fd);
    printf("Socket线程：退出\n");
    pthread_exit(NULL);
}

// ===================== 原有子线程（保留不变，仅修改中断线程和数据接收线程） =====================
// 队列操作
int queue_push(const char* data) {
    pthread_mutex_lock(&g_queue_mutex);
    int next_tail = (g_queue_tail + 1) % QUEUE_MAX_SIZE;
    if (next_tail == g_queue_head) {
        fprintf(stderr, "[队列] 队列已满，丢弃数据：%s\n", data);
        pthread_mutex_unlock(&g_queue_mutex);
        return -1;
    }
    strncpy(g_parse_queue[g_queue_tail].data, data, PAYLOAD_MAX_LEN - 1);
    g_parse_queue[g_queue_tail].valid = 1;
    g_queue_tail = next_tail;
    pthread_cond_signal(&g_queue_cond);
    pthread_mutex_unlock(&g_queue_mutex);
    return 0;
}

int queue_pop(char* out_data) {
    pthread_mutex_lock(&g_queue_mutex);
    while (g_queue_head == g_queue_tail && !g_exit_flag) {
        pthread_cond_wait(&g_queue_cond, &g_queue_mutex);
    }
    if (g_exit_flag) {
        pthread_mutex_unlock(&g_queue_mutex);
        return -1;
    }
    strncpy(out_data, g_parse_queue[g_queue_head].data, PAYLOAD_MAX_LEN - 1);
    g_parse_queue[g_queue_head].valid = 0;
    g_queue_head = (g_queue_head + 1) % QUEUE_MAX_SIZE;
    pthread_mutex_unlock(&g_queue_mutex);
    return 0;
}

// 信号处理（新增：清理状态机消息队列）
void sig_handler(int signo) {
    g_exit_flag = 1;
    pthread_cond_broadcast(&g_cond);
    pthread_cond_broadcast(&g_queue_cond);
    if (g_msqid != -1) msgctl(g_msqid, IPC_RMID, NULL);
    if (g_state_msqid != -1) msgctl(g_state_msqid, IPC_RMID, NULL); // 新增
    pthread_mutex_destroy(&g_mutex);
    pthread_mutex_destroy(&g_queue_mutex);
    pthread_mutex_destroy(&g_state_mutex);
    pthread_cond_destroy(&g_cond);
    pthread_cond_destroy(&g_queue_cond);
    printf("\n[客户端] 已退出并清理资源\n");
}

// 时隙中断线程（修改：新增唤醒数据接收线程的逻辑）
void* interrupt_thread(void* arg) {
    printf("[中断线程] 启动 | 监听服务端中断通知...\n");
    MsgData_t recv_msg;

    while (!g_exit_flag) {
        memset(&recv_msg, 0, sizeof(MsgData_t));
        int ret = msgrcv(g_msqid, &recv_msg, PAYLOAD_MAX_LEN, MSG_TYPE_INTERRUPT, MSG_NOERROR | IPC_NOWAIT);
        if (ret > 0) {
            pthread_mutex_lock(&g_mutex);
            g_interrupt_triggered = 1;
            g_interrupt_count++;
            printf("\n[中断线程] 收到中断通知（第%d次）：%s\n", g_interrupt_count, recv_msg.data);
            pthread_mutex_unlock(&g_mutex);
            
            // 新增：唤醒数据接收线程（核心修复点1）
            pthread_cond_signal(&g_cond);
        } else if (errno != ENOMSG) {
            perror("[中断线程] msgrcv异常");
        }
        usleep(50000);
    }
    pthread_exit(NULL);
}

// 状态机线程（修改：从消息队列读取状态切换指令）
void* proto_state_machine_thread(void* arg) {
    printf("[状态机线程] 启动 | 监听状态切换消息...\n");
    StateChangeMsg_t state_msg;

    while (!g_exit_flag) {
        // 读取状态切换消息（非阻塞，避免卡死）
        memset(&state_msg, 0, sizeof(StateChangeMsg_t));
        int ret = msgrcv(g_state_msqid, &state_msg, sizeof(ProtoState_t), 
                         MSG_TYPE_STATE_CHANGE, IPC_NOWAIT | MSG_NOERROR);
        if (ret > 0) {
            // 收到消息后，调用原set_proto_state修改状态（保证线程安全）
            set_proto_state(state_msg.new_state);
        } else if (errno != ENOMSG) {
            perror("[状态机线程] 读取状态切换消息异常");
        }
        usleep(100000); // 100ms检测一次消息队列
    }
    printf("[状态机线程] 退出\n");
    pthread_exit(NULL);
}

// 数据接收线程（修改：优化中断状态检测逻辑，确保能读到业务数据）
void* data_receive_thread(void* arg) {
    printf("[接收线程] 启动 | 等待中断触发接收数据...\n");
    MsgData_t recv_msg;

    while (!g_exit_flag) {
        // 步骤1：等待中断触发（优化：循环检测，避免单次唤醒后未读到数据）
        pthread_mutex_lock(&g_mutex);
        while (!g_interrupt_triggered && !g_exit_flag) {
            pthread_cond_wait(&g_cond, &g_mutex);
        }
        if (g_exit_flag) {
            pthread_mutex_unlock(&g_mutex);
            break;
        }
        pthread_mutex_unlock(&g_mutex);

        // 步骤2：非阻塞读取FPGA业务数据（核心修复点2：确保IPC_NOWAIT）
        memset(&recv_msg, 0, sizeof(MsgData_t));
        int ret = msgrcv(g_msqid, &recv_msg, PAYLOAD_MAX_LEN, MSG_TYPE_SERVER_DATA, IPC_NOWAIT | MSG_NOERROR);
        if (ret > 0) {
            printf("[接收线程] 收到服务端数据：%s\n", recv_msg.data);
            char parse_data[PAYLOAD_MAX_LEN] = {0};
            snprintf(parse_data, PAYLOAD_MAX_LEN,
                    "client_%d_forward: %s, interrupt=%d",
                    getpid(), recv_msg.data, g_interrupt_count);
            queue_push(parse_data);
        } else if (errno == ENOMSG) {
            // 无数据时仅打印提示，不报错
            printf("[接收线程] 未读取到服务端业务数据（errno=ENOMSG）\n");
        } else {
            perror("[接收线程] 接收服务端数据失败");
        }

        // 步骤3：重置中断标记（必须放在读取数据后）
        pthread_mutex_lock(&g_mutex);
        g_interrupt_triggered = 0;
        pthread_mutex_unlock(&g_mutex);
        
        // 新增：短暂休眠，避免CPU空转
        usleep(10000);
    }
    pthread_exit(NULL);
}

// 数据下发线程（保留，新增详细日志）
void* data_send_thread(void* arg) {
    printf("[下发线程] 启动 | 等待解析数据...\n");
    char forward_data[PAYLOAD_MAX_LEN];
    MsgData_t send_msg;
    int send_success_count = 0;
    int send_fail_count = 0;

    while (!g_exit_flag) {
        if (queue_pop(forward_data) != 0) {
            continue;
        }

        memset(&send_msg, 0, sizeof(MsgData_t));
        send_msg.mtype = MSG_TYPE_CLIENT_FORWARD;
        strncpy(send_msg.data, forward_data, PAYLOAD_MAX_LEN - 1);
        
        int ret = msgsnd(g_msqid, &send_msg, strlen(send_msg.data) + 1, IPC_NOWAIT);
        if (ret == -1) {
            send_fail_count++;
            perror("[下发线程] 发送数据失败");
            fprintf(stderr, "[下发线程] 失败次数：%d | 待发送数据：%s\n", send_fail_count, forward_data);
        } else {
            send_success_count++;
            printf("[下发线程] 转发数据到服务端（成功%d次）：%s\n", send_success_count, send_msg.data);
        }
    }
    printf("[下发线程] 退出 | 累计成功：%d次，失败：%d次\n", send_success_count, send_fail_count);
    pthread_exit(NULL);
}

// -------------------------- 主函数 --------------------------
int main() {
    key_t key, state_key;
    pthread_t tid_socket, tid_state, tid_interrupt, tid_receive, tid_send;

    // 初始化
    signal(EXIT_SIGNAL, sig_handler);

    // 创建原有消息队列（如果不需要可注释）
    key = ftok(MSG_FILE, 'z');
    if (key == -1) { perror("ftok failed"); return -1; }
    g_msqid = msgget(key, 0666 | IPC_CREAT);
    if (g_msqid == -1) { perror("msgget failed"); return -1; }

    // 新增：创建状态机专用消息队列
    state_key = ftok(STATE_MSG_FILE, 's');
    if (state_key == -1) { perror("ftok state queue failed"); return -1; }
    g_state_msqid = msgget(state_key, 0666 | IPC_CREAT);
    if (g_state_msqid == -1) { perror("msgget state queue failed"); return -1; }

    printf("ARM MSQID：%d | 状态机MSQID：%d | PID：%d\n", g_msqid, g_state_msqid, getpid());

    // 创建所有线程
    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    
    pthread_create(&tid_socket, &attr, socket_server_thread, NULL); // Socket线程
    pthread_create(&tid_state, &attr, proto_state_machine_thread, NULL); // 状态机线程
    pthread_create(&tid_interrupt, &attr, interrupt_thread, NULL); // 中断线程
    pthread_create(&tid_receive, &attr, data_receive_thread, NULL); // 数据接收线程
    pthread_create(&tid_send, &attr, data_send_thread, NULL); // 数据下发线程
    
    pthread_attr_destroy(&attr);

    // 主线程阻塞等待退出信号
    while (!g_exit_flag) {
        sleep(1);
    }

    // 清理资源
    sleep(1);
    printf("主程序：退出\n");
    return 0;
}
