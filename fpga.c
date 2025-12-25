#include <stdio.h>
#include <stdlib.h>
#include <sys/msg.h>
#include <stdint.h>
#include <string.h>
#include <signal.h>
#include <errno.h>
#include <unistd.h>
#include <pthread.h>
#include <fcntl.h>
#include <termios.h>
#include <time.h>

// ===================== 全局配置 =====================
#define MSG_FILE "./msg_queue.key"
#define EXIT_SIGNAL SIGINT
#define PAYLOAD_MAX_LEN 1024

// 消息类型定义
#define MSG_TYPE_INTERRUPT  1  // 服务端→客户端：中断通知
#define MSG_TYPE_SERVER_DATA 2 // 服务端→客户端：业务数据
#define MSG_TYPE_CLIENT_FORWARD 3 // 客户端→服务端：转发数据

// 全局变量
volatile sig_atomic_t g_exit_flag = 0;
int g_msqid = -1;
pthread_mutex_t g_key_mutex = PTHREAD_MUTEX_INITIALIZER;

// 消息结构体（Linux消息队列要求：第一个字段必须是long，且仅发送有效数据）
typedef struct {
    long mtype;                 // 消息类型（必须是long）
    char data[PAYLOAD_MAX_LEN]; // 有效数据（简化结构体，避免长度错误）
} MsgData_t;

// ===================== 终端配置 =====================
void set_terminal_nonblock() {
    struct termios tty_attr;
    tcgetattr(STDIN_FILENO, &tty_attr);
    tty_attr.c_lflag &= ~(ICANON | ECHO);
    tcsetattr(STDIN_FILENO, TCSANOW, &tty_attr);
    fcntl(STDIN_FILENO, F_SETFL, fcntl(STDIN_FILENO, F_GETFL) | O_NONBLOCK);
}

void restore_terminal() {
    struct termios tty_attr;
    tcgetattr(STDIN_FILENO, &tty_attr);
    tty_attr.c_lflag |= (ICANON | ECHO);
    tcsetattr(STDIN_FILENO, TCSANOW, &tty_attr);
}

// ===================== 信号处理 =====================
void sig_handler(int signo) {
    g_exit_flag = 1;
    restore_terminal();
    if (g_msqid != -1) msgctl(g_msqid, IPC_RMID, NULL);
    pthread_mutex_destroy(&g_key_mutex);
    printf("\n[服务端] 已退出并清理资源\n");
}

// ===================== 生成业务数据 =====================
void generate_server_data(MsgData_t* msg) {
    memset(msg, 0, sizeof(MsgData_t));
    msg->mtype = MSG_TYPE_SERVER_DATA;
    time_t now = time(NULL);
    int rand_num = rand() % 1000;
    snprintf(msg->data, PAYLOAD_MAX_LEN, 
            "server_data: timestamp=%ld, rand=%d, pid=%d", now, rand_num, getpid());
}

// ===================== 键盘监听线程 =====================
void* server_keyboard_thread(void* arg) {
    printf("[服务端键盘] 启动 | 按下 'i' 触发客户端中断 | 按下 'q' 退出\n");
    char input;
    while (!g_exit_flag) {
        if (read(STDIN_FILENO, &input, 1) > 0) {
            pthread_mutex_lock(&g_key_mutex);
            if (input == 'i') {
                // 1. 发送中断通知
                MsgData_t interrupt_msg = {0};
                interrupt_msg.mtype = MSG_TYPE_INTERRUPT;
                snprintf(interrupt_msg.data, PAYLOAD_MAX_LEN, "server %d trigger interrupt", getpid());
                // msgsnd第三个参数：有效数据长度（strlen+1包含'\0'）
                int ret = msgsnd(g_msqid, &interrupt_msg, strlen(interrupt_msg.data) + 1, IPC_NOWAIT);
                if (ret == -1) {
                    perror("[服务端] 发送中断通知失败");
                } else {
                    printf("\n[服务端] 已发送中断通知：%s\n", interrupt_msg.data);
                }
                // 2. 发送业务数据
                MsgData_t data_msg = {0};
                generate_server_data(&data_msg);
                ret = msgsnd(g_msqid, &data_msg, strlen(data_msg.data) + 1, IPC_NOWAIT);
                if (ret == -1) {
                    perror("[服务端] 推送业务数据失败");
                } else {
                    printf("[服务端] 已推送业务数据：%s\n", data_msg.data);
                }
            } else if (input == 'q') {
                g_exit_flag = 1;
                printf("[服务端] 接收到退出指令\n");
            }
            pthread_mutex_unlock(&g_key_mutex);
        }
        usleep(50000);
    }
    pthread_exit(NULL);
}

// ===================== 主函数 =====================
int main() {
    key_t key;
    MsgData_t recv_msg;
    pthread_t tid_keyboard;

    // 初始化
    srand(time(NULL));
    signal(EXIT_SIGNAL, sig_handler);
    set_terminal_nonblock();

    // 创建消息队列（关键：0666权限 + IPC_CREAT|IPC_EXCL确保全新创建）
    key = ftok(MSG_FILE, 'z');
    if (key == -1) { perror("ftok failed"); return -1; }
    g_msqid = msgget(key, IPC_CREAT | IPC_EXCL | 0666);
    if (g_msqid == -1 && errno == EEXIST) {
        g_msqid = msgget(key, 0666); // 已存在则打开
    }
    if (g_msqid == -1) { perror("msgget failed"); return -1; }

    printf("服务端MSQID：%d | PID：%d\n", g_msqid, getpid());
    
    // 创建键盘线程
    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    pthread_create(&tid_keyboard, &attr, server_keyboard_thread, NULL);
    pthread_attr_destroy(&attr);

    // 监听客户端转发数据
    printf("[服务端] 开始监听客户端转发数据...\n");
    while (!g_exit_flag) {
        memset(&recv_msg, 0, sizeof(MsgData_t));
        // 接收客户端转发数据（MSG_NOERROR：截断超长数据）
        int ret = msgrcv(g_msqid, &recv_msg, PAYLOAD_MAX_LEN, MSG_TYPE_CLIENT_FORWARD, MSG_NOERROR | IPC_NOWAIT);
        if (ret > 0) {
            printf("\n[服务端] 收到客户端转发数据：\n");
            printf("  类型：%ld | 长度：%d | 内容：%s\n", recv_msg.mtype, ret, recv_msg.data);
        } else if (errno != ENOMSG) {
            perror("[服务端] msgrcv异常");
        }
        usleep(100000);
    }

    // 清理
    restore_terminal();
    sleep(1);
    return 0;
}
