#include "../include/common.h"
#include "../include/thread_interface.h"

#define CONTROLLER_BUFFER_SIZE 1024

void* controller_server_thread(void* arg) {
    (void)arg;
    int server_fd;
    struct sockaddr_in server_addr, client_addr;
    socklen_t addr_len = sizeof(client_addr);
    char buffer[CONTROLLER_BUFFER_SIZE];
    int received_len;
    int in_master_control = 0;

    server_fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (server_fd < 0) {
        perror("[总控线程] Socket创建失败");
        pthread_exit(NULL);
    }

    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(UDP_PORT_CONTROL);

    if (bind(server_fd, (struct sockaddr*)&server_addr, sizeof(server_addr)) < 0) {
        perror("[总控线程] Socket绑定失败");
        close(server_fd);
        pthread_exit(NULL);
    }

    int flags = fcntl(server_fd, F_GETFL, 0);
    fcntl(server_fd, F_SETFL, flags | O_NONBLOCK);

    printf("[总控线程] UDP服务器启动，监听端口：%d\n", UDP_PORT_CONTROL);

    while (!g_exit_flag) {
        received_len = recvfrom(server_fd, buffer, CONTROLLER_BUFFER_SIZE, 0, 
                              (struct sockaddr*)&client_addr, &addr_len);

        if (received_len < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                if (!in_master_control) {
                    in_master_control = 1;
                    printf("[总控线程] 进入总控模式（PC未连接）\n");
                }
                
                if (in_master_control) {
                    usleep(5000000);
                } else {
                    usleep(100000);
                }
                continue;
            }
            perror("[总控线程] 接收数据失败");
            continue;
        }

        if (in_master_control) {
            in_master_control = 0;
            printf("[总控线程] 退出总控模式（PC已连接）\n");
        }

        printf("\n=====================================\n");
        printf("[总控线程] 收到PC端 %s:%d 数据，长度：%d\n", 
               inet_ntoa(client_addr.sin_addr), 
               ntohs(client_addr.sin_port), received_len);

        g_client_fd = server_fd;
        memcpy(&g_client_addr, &client_addr, sizeof(client_addr));

        uint8_t cmd;
        uint16_t body_len;
        uint8_t* body;

        if (received_len >= 3) {
            cmd = buffer[2];
            body_len = (buffer[0] << 8) | buffer[1];
            
            if (body_len > 0 && received_len >= 3 + body_len) {
                body = (uint8_t*)buffer + 3;
                handle_pc_command(server_fd, cmd, body_len, body);
            } else {
                handle_pc_command(server_fd, cmd, 0, NULL);
            }
        }

        printf("=====================================\n");
    }

    close(server_fd);
    printf("[总控线程] 退出\n");
    pthread_exit(NULL);
}
