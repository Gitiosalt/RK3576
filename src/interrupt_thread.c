#include "../include/common.h"
#include "../include/thread_interface.h"

// 向PC发送时隙响应
void send_slot_response(uint8_t slot_number) {
    int udp_socket;
    struct sockaddr_in pc_addr;
    
    udp_socket = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_socket < 0) {
        perror("[时隙中断线程] 创建发送socket失败");
        return;
    }
    
    memset(&pc_addr, 0, sizeof(pc_addr));
    pc_addr.sin_family = AF_INET;
    pc_addr.sin_port = htons(UDP_PORT_BUSINESS);
    pc_addr.sin_addr.s_addr = inet_addr("192.168.1.127");
    
    typedef struct {
        uint8_t slot_number;
        char     arm_id[16];
    } ResponseData;
    
    ResponseData response_data;
    response_data.slot_number = slot_number;
    strncpy(response_data.arm_id, ARM_ID, sizeof(response_data.arm_id) - 1);
    response_data.arm_id[sizeof(response_data.arm_id) - 1] = '\0';
    
    size_t frame_len = sizeof(uint8_t) + sizeof(uint16_t) + sizeof(ResponseData);
    uint8_t* frame = (uint8_t*)malloc(frame_len);
    if (frame == NULL) {
        perror("[时隙中断线程] 内存分配失败");
        close(udp_socket);
        return;
    }
    
    frame[0] = 0x02;
    *((uint16_t*)(frame + 1)) = htons((uint16_t)sizeof(ResponseData));
    memcpy(frame + 3, &response_data, sizeof(ResponseData));
    
    int send_len = sendto(udp_socket, frame, frame_len, 0, 
                         (struct sockaddr*)&pc_addr, sizeof(pc_addr));
    
    if (send_len < 0) {
        perror("[时隙中断线程] 发送响应失败");
    } else {
        printf("[时隙中断线程] 发送时隙响应：时隙号=%d, ARM_ID=%s\n", 
               slot_number, ARM_ID);
    }
    
    free(frame);
    close(udp_socket);
}

// 时隙中断线程（合并udp_thread功能，监听端口2）
void* interrupt_thread(void* arg) {
    (void)arg;
    int udp_socket;
    struct sockaddr_in server_addr, client_addr;
    socklen_t addr_len = sizeof(client_addr);
    char buffer[UDP_BUFFER_SIZE];
    int received_len;

    udp_socket = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_socket < 0) {
        perror("[时隙中断线程] 创建socket失败");
        pthread_exit(NULL);
    }

    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = htonl(INADDR_ANY);
    server_addr.sin_port = htons(UDP_PORT_SLOT_SYNC);

    if (bind(udp_socket, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
        perror("[时隙中断线程] 绑定socket失败");
        close(udp_socket);
        pthread_exit(NULL);
    }

    int flags = fcntl(udp_socket, F_GETFL, 0);
    fcntl(udp_socket, F_SETFL, flags | O_NONBLOCK);

    printf("[时隙中断线程] 启动成功，监听端口：%d\n", UDP_PORT_SLOT_SYNC);
    printf("[时隙中断线程] 等待接收PC时隙广播...\n");

    while (!g_exit_flag) {
        received_len = recvfrom(udp_socket, buffer, UDP_BUFFER_SIZE, 0,
                               (struct sockaddr*)&client_addr, &addr_len);
        
        if (received_len < 0) {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
                usleep(100000);
                continue;
            }
            perror("[时隙中断线程] 接收数据失败");
            continue;
        }

        if (received_len >= 3) {
            uint8_t frame_function = buffer[0];
            uint16_t frame_length = ntohs(*(uint16_t*)(buffer + 1));
            
            if (frame_function == 0x01 && received_len >= 3 + frame_length) {
                uint8_t slot_number = buffer[3];
                
                printf("[时隙中断线程] 收到时隙广播：时隙号=%d，来源：%s:%d\n", 
                       slot_number, inet_ntoa(client_addr.sin_addr), ntohs(client_addr.sin_port));
                
                send_slot_response(slot_number);
                
                NetMsg_S slot_msg;
                slot_msg.msg_src = INTERRUPT_THREAD;
                slot_msg.msg_dst = DATA_RECV_THREAD;
                slot_msg.msg_type = Msg_TsIrp;
                slot_msg.data_len = 1;
                slot_msg.data_buf[0] = slot_number;
                
                if (msg_queue_push(&slot_msg) < 0) {
                    perror("[时隙中断线程] 发送时隙号失败");
                }
            }
        }
    }

    close(udp_socket);
    printf("[时隙中断线程] 已退出\n");
    pthread_exit(NULL);
}
