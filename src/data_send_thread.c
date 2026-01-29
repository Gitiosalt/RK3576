#include "../include/common.h"
#include "../include/thread_interface.h"

void* data_send_thread(void* arg) {
    (void)arg;
    printf("[下发线程] 启动 | 从消息队列读取数据并通过UDP发送...\n");
    NetMsg_S send_msg;
    int send_success_count = 0;
    int send_fail_count = 0;

    while (!g_exit_flag) {
        memset(&send_msg, 0, sizeof(NetMsg_S));
        int ret = msg_queue_pop(&send_msg, DATA_SEND_THREAD);
        
        if (ret < 0) {
            usleep(100000);
            continue;
        }
        
        if (g_client_fd < 0) {
            fprintf(stderr, "[下发线程] PC未连接，无法发送数据\n");
            continue;
        }
        
        size_t frame_total_len = sizeof(uint16_t) + sizeof(uint8_t) + send_msg.data_len;
        uint8_t* frame_buf = (uint8_t*)malloc(frame_total_len);
        if (frame_buf == NULL) {
            perror("[下发线程] 内存分配失败");
            send_fail_count++;
            continue;
        }
        
        uint16_t net_body_len = htons(send_msg.data_len);
        memcpy(frame_buf, &net_body_len, sizeof(uint16_t));
        frame_buf[2] = CMD_SMALL_NET_MSG;
        if (send_msg.data_len > 0) {
            memcpy(frame_buf + 3, send_msg.data_buf, send_msg.data_len);
        }
        
        ssize_t sent = sendto(g_client_fd, frame_buf, frame_total_len, 0, 
                            (struct sockaddr*)&g_client_addr, sizeof(g_client_addr));
        free(frame_buf);
        
        if (sent == -1) {
            send_fail_count++;
            perror("[下发线程] UDP发送失败");
            fprintf(stderr, "[下发线程] 失败次数：%d | 消息类型：%d\n", send_fail_count, send_msg.msg_type);
        } else {
            send_success_count++;
            printf("[下发线程] UDP发送成功（成功%d次）| 消息类型：%d, 数据长度：%d\n", 
                   send_success_count, send_msg.msg_type, send_msg.data_len);
        }
    }
    printf("[下发线程] 退出 | 累计成功：%d次，失败：%d次\n", send_success_count, send_fail_count);
    pthread_exit(NULL);
}
