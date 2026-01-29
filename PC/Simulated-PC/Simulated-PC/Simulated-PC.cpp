#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <WinSock2.h>
#include <Windows.h>
#include <conio.h>

#pragma comment(lib,"ws2_32.lib")
#pragma warning(disable:4996)
#pragma warning(disable:6031)

#define SERVER_IP     "192.168.1.2"
#define SERVER_PORT   8889
#define BUFFER_SIZE   1024

#define CMD_NETWORK_START       0x01
#define CMD_NETWORK_AUTO_RUN    0x02
#define CMD_MX_MODE             0x03
#define CMD_REPLACE_CHAIN       0x04
#define CMD_SEND_DATA           0x05
#define CMD_BIG_NET_SLOT        0x06
#define CMD_SMALL_NET_MSG       0x07
#define CMD_RECV_DATA           0x08
#define CMD_CONTROL_NET_IND     0x09
#define CMD_CONTROL_COMFIRM     0x0A
#define CMD_LOSECONTROL_IND     0x0B
#define CMD_LOSECONTROL_CONFIRM 0x0C
#define CMD_CANCEL_RANGE        0x0D
#define CMD_RESUME_RANGE        0x0E
#define CMD_APPLY_SLOT          0x0F
#define CMD_CANCEL_SLOT         0x10
#define CMD_NODE_JOIN_START     0x11
#define CMD_NODE_LEAVE_START    0x12
#define CMD_BASE_SET            0x13
#define CMD_GET_ID              0x14
#define CMD_SEND_ID             0x15
#define CMD_SET_RUN_MODE        0x16
#define CMD_AUTO_REPORT_START   0x17
#define CMD_AUTO_REPORT_STOP    0x18

#pragma pack(push, 1)
typedef struct {
    uint16_t data_len;
    uint8_t  cmd_code;
    uint8_t  data_body[1];
} DataFrame;
#pragma pack(pop)

WSADATA     wsaData;
SOCKET      ArmSocket = INVALID_SOCKET;
SOCKADDR_IN ServerAddr = { 0 };
SOCKADDR_IN FromAddr = { 0 };
int         FromAddrLen = sizeof(FromAddr);

int winsock_init(void) {
    if (WSAStartup(MAKEWORD(2, 2), &wsaData) != 0) {
        printf("Winsock初始化失败！错误代码：%d\n", WSAGetLastError());
        return -1;
    }
    if (LOBYTE(wsaData.wVersion) != 2 || HIBYTE(wsaData.wVersion) != 2) {
        printf("不支持的Winsock版本！\n");
        WSACleanup();
        return -2;
    }
    printf("Winsock初始化成功（版本2.2）\n");
    return 0;
}

int socket_create(void) {
    ArmSocket = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    if (ArmSocket == INVALID_SOCKET) {
        printf("Socket创建失败！错误代码：%d\n", WSAGetLastError());
        return -1;
    }
    ServerAddr.sin_family = AF_INET;
    ServerAddr.sin_port = htons(SERVER_PORT);
    ServerAddr.sin_addr.S_un.S_addr = inet_addr(SERVER_IP);
    if (ServerAddr.sin_addr.S_un.S_addr == INADDR_NONE) {
        printf("IP地址格式错误！\n");
        closesocket(ArmSocket);
        return -2;
    }
    printf("Socket创建成功，目标地址：%s:%d\n", SERVER_IP, SERVER_PORT);
    return 0;
}

int send_frame(uint8_t cmd_code, uint16_t body_len, const uint8_t* body_data) {
    if (ArmSocket == INVALID_SOCKET) {
        printf("Socket未初始化，无法发送帧\n");
        return -1;
    }
    size_t frame_total_len = sizeof(DataFrame) - 1 + body_len;
    DataFrame* frame = (DataFrame*)malloc((int)frame_total_len);
    if (frame == NULL) {
        printf("帧内存分配失败\n");
        return -2;
    }

    frame->data_len = htons(body_len);
    frame->cmd_code = cmd_code;
    if (body_len > 0 && body_data != NULL) {
        memcpy(frame->data_body, body_data, body_len);
    }

    int send_len = sendto(ArmSocket, (char*)frame, (int)frame_total_len, 0,
        (SOCKADDR*)&ServerAddr, sizeof(ServerAddr));
    free(frame);

    if (send_len == SOCKET_ERROR) {
        printf("发送帧失败（指令码：0x%02X），错误代码：%d\n", cmd_code, WSAGetLastError());
        return -3;
    }
    printf("\n[PC发送] 指令码0x%02X，数据体长度：%d字节，内容：%.*s\n",
        cmd_code, body_len, body_len, body_data);
    return 0;
}

int recv_frame(uint8_t* out_cmd, uint16_t* out_body_len, uint8_t* out_body, size_t max_body_len, uint8_t expected_cmd) {
    if (ArmSocket == INVALID_SOCKET) {
        printf("Socket未初始化，无法接收帧\n");
        return -1;
    }

    uint8_t recv_buffer[BUFFER_SIZE];
    int recv_len = recvfrom(ArmSocket, (char*)recv_buffer, BUFFER_SIZE, 0,
        (SOCKADDR*)&FromAddr, &FromAddrLen);
    if (recv_len == SOCKET_ERROR) {
        printf("接收数据失败，错误代码：%d\n", WSAGetLastError());
        return -2;
    }
    else if (recv_len == 0) {
        printf("ARM端已断开连接\n");
        return 0;
    }

    if (recv_len < 3) {
        printf("接收数据长度不足（至少3字节）\n");
        return -3;
    }

    uint16_t net_body_len = 0;
    memcpy(&net_body_len, recv_buffer, sizeof(uint16_t));
    *out_body_len = ntohs(net_body_len);
    *out_cmd = recv_buffer[2];

    if (*out_body_len > 0) {
        if (*out_body_len > (uint16_t)max_body_len) {
            printf("数据体过长\n");
            return -4;
        }
        if (recv_len < 3 + *out_body_len) {
            printf("数据体接收不完整\n");
            return -5;
        }
        memcpy(out_body, recv_buffer + 3, *out_body_len);
    }

    printf("[PC接收] ARM响应指令码0x%02X", *out_cmd);

    if (expected_cmd != 0xFF && *out_cmd != expected_cmd) {
        printf(" (预期0x%02X，不匹配！)", expected_cmd);
    }

    printf("，数据体长度：%d字节\n", *out_body_len);

    if (*out_body_len > 0) {
        printf("[PC接收] 数据内容：");
        if (*out_cmd == 0x08 || *out_cmd == 0x06 || *out_cmd == 0x09 || *out_cmd == 0x0B) {
            for (int i = 0; i < *out_body_len; i++) {
                printf("%02X ", out_body[i]);
            }
            printf("\n");
        }
        else {
            for (int i = 0; i < *out_body_len; i++) {
                printf("0x%02X ", out_body[i]);
            }
            printf("\n");
        }
    }

    return 1;
}

void recv_arm_response(uint8_t expected_cmd) {
    uint8_t resp_cmd;
    uint16_t resp_len;
    uint8_t resp_body[BUFFER_SIZE];

    fd_set read_fds;
    FD_ZERO(&read_fds);
    FD_SET(ArmSocket, &read_fds);
    struct timeval tv = { 1, 0 };
    int ret = select(0, &read_fds, NULL, NULL, &tv);
    if (ret > 0) {
        recv_frame(&resp_cmd, &resp_len, resp_body, BUFFER_SIZE, expected_cmd);
    }
}

int get_arm_id() {
    printf("\n========== 获取ARM设备ID ==========\n");

    uint8_t resp_cmd;
    uint16_t resp_len;
    uint8_t resp_body[BUFFER_SIZE];

    int ret = send_frame(CMD_GET_ID, 0, NULL);
    if (ret != 0) {
        printf("发送ID请求失败\n");
        return -1;
    }

    ret = recv_frame(&resp_cmd, &resp_len, resp_body, BUFFER_SIZE, CMD_SEND_ID);
    if (ret <= 0) {
        printf("接收ID响应失败\n");
        return -2;
    }

    if (resp_cmd == CMD_SEND_ID) {
        printf("ARM设备ID: ");
        for (int i = 0; i < resp_len; i++) {
            printf("%c", resp_body[i]);
        }
        printf(" (二进制长度: %d字节)\n", resp_len);
        return 0;
    }
    else {
        printf("收到错误响应指令码: 0x%02X\n", resp_cmd);
        return -3;
    }
}

void send_test_commands() {
    printf("\n========== 开始发送测试指令 ==========\n");

    uint8_t data_run[3] = { 0x72, 0x75, 0x6E };
    uint8_t data_mode[2] = { 0x30, 0x32 };
    uint8_t data_chain[4] = { 0x63, 0x68, 0x61, 0x69 };
    uint8_t data_set[3] = { 0x73, 0x65, 0x74 };
    uint8_t data_join[5] = { 0x6A, 0x6F, 0x69, 0x6E, 0x31 };

    send_frame(CMD_NETWORK_START, 0, NULL);
    Sleep(500);
    recv_arm_response(CMD_BIG_NET_SLOT);

    send_frame(CMD_NETWORK_AUTO_RUN, 3, data_run);
    Sleep(500);
    recv_arm_response(CMD_SMALL_NET_MSG);

    send_frame(CMD_MX_MODE, 2, data_mode);
    Sleep(500);
    recv_arm_response(CMD_RECV_DATA);

    send_frame(CMD_REPLACE_CHAIN, 4, data_chain);
    Sleep(500);
    recv_arm_response(CMD_CONTROL_NET_IND);

    send_frame(CMD_BASE_SET, 3, data_set);
    Sleep(500);
    recv_arm_response(CMD_LOSECONTROL_IND);

    send_frame(CMD_NODE_JOIN_START, 5, data_join);
    Sleep(500);
    recv_arm_response(0xFF);

    printf("========== 测试指令发送完成 ==========\n");
}

void socket_cleanup(void) {
    if (ArmSocket != INVALID_SOCKET) {
        closesocket(ArmSocket);
        ArmSocket = INVALID_SOCKET;
    }
    WSACleanup();
    printf("资源清理完成\n");
}

int main(void) {
    if (winsock_init() != 0) {
        system("pause");
        return -1;
    }

    if (socket_create() != 0) {
        WSACleanup();
        system("pause");
        return -1;
    }

    get_arm_id();
    Sleep(1000);

    send_test_commands();

    printf("\n按任意键退出...\n");
    _getch();

    socket_cleanup();
    system("pause");
    return 0;
}
