#include "../include/common.h"
#include "../include/thread_interface.h"

#define SLOT_DATA_LENGTH 98

void* data_receive_thread(void* arg) {
    (void)arg;
    int udp_socket;
    struct sockaddr_in server_addr, client_addr;
    socklen_t addr_len = sizeof(client_addr);
    char buffer[UDP_BUFFER_SIZE];
    int received_len;
    NetMsg_S slot_msg;

    udp_socket = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_socket < 0) {
        perror("[接收线程] 创建socket失败");
        pthread_exit(NULL);
    }

    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = htonl(INADDR_ANY);
    server_addr.sin_port = htons(UDP_PORT_BUSINESS);

    if (bind(udp_socket, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
        perror("[接收线程] 绑定socket失败");
        close(udp_socket);
        pthread_exit(NULL);
    }

    int flags = fcntl(udp_socket, F_GETFL, 0);
    fcntl(udp_socket, F_SETFL, flags | O_NONBLOCK);

    printf("[接收线程] 启动成功，监听端口：%d\n", UDP_PORT_BUSINESS);
    printf("[接收线程] 等待消息队列的时隙号消息...\n");

    while (!g_exit_flag) {
        memset(&slot_msg, 0, sizeof(slot_msg));
        int ret = msg_queue_pop(&slot_msg, DATA_RECV_THREAD);
        
        if (ret < 0) {
            if (errno == EINTR) {
                continue;
            }
            perror("[接收线程] 接收时隙号消息失败");
            continue;
        }

        printf("[接收线程] 收到时隙号=%d，从端口3接收业务数据...\n", slot_msg.data_buf[0]);

        int retry_count = 0;
        int max_retries = 5;
        
        while (retry_count < max_retries) {
            received_len = recvfrom(udp_socket, buffer, UDP_BUFFER_SIZE, MSG_DONTWAIT,
                                   (struct sockaddr*)&client_addr, &addr_len);
            
            if (received_len > 0) {
                break;
            } else if (received_len < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    usleep(50000);  // 等待50ms
                    retry_count++;
                    continue;
                } else {
                    perror("[接收线程] 接收业务数据失败");
                    break;
                }
            }
        }
        
        if (retry_count > 0) {
            printf("[接收线程] 重试%d次后接收数据\n", retry_count);
        }
        
        if (received_len > 0) {
            printf("[接收线程] 收到业务数据，来源：%s:%d，长度：%d字节\n",
                   inet_ntoa(client_addr.sin_addr),
                   ntohs(client_addr.sin_port),
                   received_len);

            if (received_len == SLOT_DATA_LENGTH) {
                printf("[接收线程] 解析98字节业务数据...\n");
                
                printf("[接收线程] 完整98字节数据：");
                for (int i = 0; i < SLOT_DATA_LENGTH; i++) {
                    printf("%02X ", (unsigned char)buffer[i]);
                    if ((i + 1) % 16 == 0) {
                        printf("\n[接收线程]                 ");
                    }
                }
                printf("\n");
                
                uint8_t current_pos = 0;
                while (current_pos < SLOT_DATA_LENGTH) {
                    if (current_pos + 3 > SLOT_DATA_LENGTH) {
                        break;
                    }
                    
                    uint8_t receiver_node = buffer[current_pos++];
                    uint8_t msg_type = buffer[current_pos++];
                    uint8_t msg_len = buffer[current_pos++];
                    
                    bool is_last_msg = (msg_type & 0x80) != 0;
                    msg_type &= 0x7F;
                    
                    if (current_pos + msg_len > SLOT_DATA_LENGTH) {
                        printf("[接收线程] 解析错误：消息长度超出范围\n");
                        break;
                    }
                    
                    uint8_t msg_content[128] = {0};
                    uint8_t copy_len = (msg_len > 128) ? 128 : msg_len;
                    memcpy(msg_content, buffer + current_pos, copy_len);
                    current_pos += msg_len;
                    
                    printf("[接收线程] 解析到消息：接收节点=0x%02X, 消息类型=0x%02X, 长度=%d, 最后消息=%s\n", 
                           receiver_node, msg_type, msg_len, is_last_msg ? "是" : "否");
                    
                    NetMsg_S net_msg;
                    memset(&net_msg, 0, sizeof(NetMsg_S));
                    
                    net_msg.msg_src = DATA_RECV_THREAD;
                    net_msg.msg_dst = STATE_MACHINE_THREAD;
                    net_msg.data_len = copy_len;
                    memcpy(net_msg.data_buf, msg_content, copy_len);
                    
                    switch (msg_type) {
                        case 0x00:
                            net_msg.msg_type = Msg_Ts0;
                            break;
                        case 0x01:
                            net_msg.msg_type = Msg_Ts1;
                            break;
                        case 0x02:
                            net_msg.msg_type = Msg_SlotChg;
                            break;
                        case 0x03:
                            net_msg.msg_type = Msg_SlotChgfail;
                            break;
                        case 0x04:
                            net_msg.msg_type = Msg_Join;
                            break;
                        default:
                            net_msg.msg_type = Msg_RecvFalse;
                            break;
                    }
                    
                    if (msg_queue_push(&net_msg) < 0) {
                        perror("[接收线程] 发送业务数据失败");
                    } else {
                        printf("[接收线程] 消息入队成功：类型=%d, 长度=%d\n", net_msg.msg_type, net_msg.data_len);
                    }
                    
                    if (is_last_msg) {
                        break;
                    }
                }
            } else {
                printf("[接收线程] 收到的数据长度不是98字节，按原始数据处理\n");
                
                NetMsg_S data_msg;
                data_msg.msg_src = DATA_RECV_THREAD;
                data_msg.msg_dst = STATE_MACHINE_THREAD;
                data_msg.msg_type = Msg_Other;
                data_msg.data_len = (received_len > 128) ? 128 : received_len;
                memcpy(data_msg.data_buf, buffer, data_msg.data_len);
                
                if (msg_queue_push(&data_msg) < 0) {
                    perror("[接收线程] 发送业务数据失败");
                }
            }
        } else if (received_len < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
            perror("[接收线程] 接收数据失败");
        }
    }

    close(udp_socket);
    printf("[接收线程] 已退出\n");
    pthread_exit(NULL);
}
