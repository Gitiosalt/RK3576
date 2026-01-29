#include "../include/common.h"
#include "../include/thread_interface.h"
#include <signal.h>

volatile sig_atomic_t g_exit_flag = 0;

pthread_mutex_t g_state_machine_mutex = PTHREAD_MUTEX_INITIALIZER;

volatile ProtoState_t g_current_state = STATE_IDLE; // 当前状态机状态

volatile int g_client_fd = -1; // 保存PC连接的socket描述符
struct sockaddr_in g_client_addr; // 保存PC的地址信息（UDP通信用）

void sig_handler(int signo) {
    (void)signo;
    g_exit_flag = 1;
    printf("\n[客户端] 收到退出信号，正在清理资源...\n");
}

int main() {
    pthread_t tid_socket, tid_interrupt, tid_receive, tid_send;

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = sig_handler;
    sa.sa_flags = SA_RESETHAND;
    sigemptyset(&sa.sa_mask);
    sigaction(EXIT_SIGNAL, &sa, NULL);

    msg_queue_init();

    printf("应用层消息队列已初始化 | PID:%d\n", getpid());
    if (statemachine_init() != 0) {
        printf("[初始化] 状态机线程初始化失败\n");
        return -1;
    }

    if (timer_init() != 0) {
        printf("[初始化] 定时器线程初始化失败\n");
        return -1;
    }

    // 创建其他线程
    pthread_attr_t attr;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    
    pthread_create(&tid_socket, &attr, controller_server_thread, NULL); // 总控线程
    pthread_create(&tid_interrupt, &attr, interrupt_thread, NULL); // 时隙中断线程
    pthread_create(&tid_receive, &attr, data_receive_thread, NULL); // 数据接收线程
    pthread_create(&tid_send, &attr, data_send_thread, NULL); // 数据下发线程
    
    pthread_attr_destroy(&attr);

    // 主线程阻塞等待退出信号
    while (!g_exit_flag) {
        sleep(1);
    }

    // 清理资源
    printf("[主程序] 正在清理资源...\n");
    
    // 先设置消息队列退出标志，唤醒所有等待的线程
    msg_queue_set_exit();
    
    // 等待所有线程退出
    printf("[主程序] 等待所有线程退出...\n");
    sleep(2);
    
    statemachine_destroy();
    timer_destroy();
    msg_queue_destroy();
    pthread_mutex_destroy(&g_state_machine_mutex);
    
    printf("[主程序] 资源清理完成，退出\n");
    return 0;
}
