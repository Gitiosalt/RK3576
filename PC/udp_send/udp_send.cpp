#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <WinSock2.h>
#include <Windows.h>
#include <time.h>

#pragma comment(lib,"ws2_32.lib")
#pragma warning(disable:4996)

#define BROADCAST_IP    "192.168.1.255"
#define ARM_UDP_PORT    9000
#define PC_UDP_PORT     9001
#define ARM_BUSINESS_PORT 9001
#define BUFFER_SIZE     1024
#define BROADCAST_INTERVAL 1000
#define SLOT_MIN        0
#define SLOT_MAX        79
#define SLOT_DATA_LENGTH 98

#pragma pack(push, 1)

typedef struct {
    uint8_t  frame_function;
    uint16_t frame_length;
    uint8_t  data[1];
} GenericDataFrame;

typedef struct {
    uint8_t slot_number;
} SlotBroadcastData;

typedef struct {
    uint8_t slot_number;
    char     arm_id[16];
} SlotResponseData;

#define FRAME_FUNC_SLOT_BROADCAST 0x01
#define FRAME_FUNC_SLOT_RESPONSE  0x02

#pragma pack(pop)

WSADATA     wsaData;
SOCKET      broadcastSocket = INVALID_SOCKET;
SOCKET      receiveSocket = INVALID_SOCKET;
SOCKET      businessSocket = INVALID_SOCKET;
SOCKADDR_IN broadcastAddr = { 0 };
SOCKADDR_IN receiveAddr = { 0 };
SOCKADDR_IN businessAddr = { 0 };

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

int create_broadcast_socket(void) {
    broadcastSocket = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    if (broadcastSocket == INVALID_SOCKET) {
        printf("广播Socket创建失败！错误代码：%d\n", WSAGetLastError());
        return -1;
    }

    BOOL broadcastEnable = TRUE;
    if (setsockopt(broadcastSocket, SOL_SOCKET, SO_BROADCAST,
        (char*)&broadcastEnable, sizeof(broadcastEnable)) == SOCKET_ERROR) {
        printf("设置广播选项失败！错误代码：%d\n", WSAGetLastError());
        closesocket(broadcastSocket);
        broadcastSocket = INVALID_SOCKET;
        return -2;
    }

    broadcastAddr.sin_family = AF_INET;
    broadcastAddr.sin_port = htons(ARM_UDP_PORT);
    broadcastAddr.sin_addr.S_un.S_addr = inet_addr(BROADCAST_IP);
    if (broadcastAddr.sin_addr.S_un.S_addr == INADDR_NONE) {
        printf("广播地址格式错误！\n");
        closesocket(broadcastSocket);
        broadcastSocket = INVALID_SOCKET;
        return -3;
    }

    printf("广播Socket创建成功，目标地址：%s:%d\n", BROADCAST_IP, ARM_UDP_PORT);
    return 0;
}

int create_receive_socket(void) {
    receiveSocket = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    if (receiveSocket == INVALID_SOCKET) {
        printf("接收Socket创建失败！错误代码：%d\n", WSAGetLastError());
        return -1;
    }

    receiveAddr.sin_family = AF_INET;
    receiveAddr.sin_port = htons(PC_UDP_PORT);
    receiveAddr.sin_addr.S_un.S_addr = htonl(INADDR_ANY);

    if (bind(receiveSocket, (SOCKADDR*)&receiveAddr, sizeof(receiveAddr)) == SOCKET_ERROR) {
        printf("绑定接收Socket失败！错误代码：%d\n", WSAGetLastError());
        closesocket(receiveSocket);
        receiveSocket = INVALID_SOCKET;
        return -2;
    }

    printf("接收Socket创建成功，监听端口：%d\n", PC_UDP_PORT);
    return 0;
}

int create_business_socket(void) {
    businessSocket = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
    if (businessSocket == INVALID_SOCKET) {
        printf("业务Socket创建失败！错误代码：%d\n", WSAGetLastError());
        return -1;
    }

    businessAddr.sin_family = AF_INET;
    businessAddr.sin_port = htons(ARM_BUSINESS_PORT);
    businessAddr.sin_addr.S_un.S_addr = inet_addr("192.168.1.2");
    if (businessAddr.sin_addr.S_un.S_addr == INADDR_NONE) {
        printf("业务地址格式错误！\n");
        closesocket(businessSocket);
        businessSocket = INVALID_SOCKET;
        return -2;
    }

    printf("业务Socket创建成功，目标地址：192.168.1.2:%d\n", ARM_BUSINESS_PORT);
    return 0;
}

void generate_test_slot_data(uint8_t slot_data[SLOT_DATA_LENGTH]) {
    memset(slot_data, 0, SLOT_DATA_LENGTH);
    uint8_t current_pos = 0;

    uint8_t msg_types[5] = { 0x00, 0x01, 0x02, 0x03, 0x04 };

    int msg_count = rand() % 5 + 1;
    uint8_t selected_msg_types[5] = { 0 };

    for (int i = 0; i < msg_count; i++) {
        int idx = rand() % 5;
        bool duplicate = false;
        for (int j = 0; j < i; j++) {
            if (selected_msg_types[j] == msg_types[idx]) {
                duplicate = true;
                break;
            }
        }
        if (!duplicate) {
            selected_msg_types[i] = msg_types[idx];
        }
        else {
            i--;
        }
    }

    for (int i = 0; i < msg_count; i++) {
        slot_data[current_pos++] = rand() % 255 + 1;

        uint8_t msg_type = selected_msg_types[i];
        if (i == msg_count - 1) {
            msg_type |= 0x80;
        }
        slot_data[current_pos++] = msg_type;

        uint8_t msg_len = 0;
        switch (selected_msg_types[i]) {
        case 0x00:
            msg_len = 1 + 1 + 1 + (rand() % 10 + 10);
            break;
        case 0x01:
            msg_len = 1 + 1 + 1 + (rand() % 10 + 15);
            break;
        case 0x02:
            msg_len = 3;
            break;
        case 0x03:
            msg_len = 4;
            break;
        case 0x04:
            msg_len = 1;
            break;
        default:
            msg_len = rand() % 10 + 1;
        }
        slot_data[current_pos++] = msg_len;

        for (uint8_t j = 0; j < msg_len; j++) {
            if (current_pos < SLOT_DATA_LENGTH) {
                slot_data[current_pos++] = rand() % 256;
            }
            else {
                break;
            }
        }

        if (current_pos >= SLOT_DATA_LENGTH - 3) {
            break;
        }
    }

    memset(slot_data + current_pos, 0, SLOT_DATA_LENGTH - current_pos);

    printf("[业务数据] 生成的98字节测试数据（前30字节）：");
    for (int i = 0; i < 30; i++) {
        printf("%02X ", slot_data[i]);
    }
    printf("...\n");
}

int broadcast_slot_number(uint16_t slot_number) {
    if (broadcastSocket == INVALID_SOCKET) {
        printf("广播Socket未初始化，无法发送数据\n");
        return -1;
    }

    SlotBroadcastData slot_data;
    slot_data.slot_number = (uint8_t)slot_number;

    size_t frame_len = sizeof(GenericDataFrame) - 1 + sizeof(SlotBroadcastData);
    GenericDataFrame* frame = (GenericDataFrame*)malloc(frame_len);
    if (frame == NULL) {
        printf("内存分配失败\n");
        return -2;
    }

    frame->frame_function = FRAME_FUNC_SLOT_BROADCAST;
    frame->frame_length = htons(sizeof(SlotBroadcastData));
    memcpy(frame->data, &slot_data, sizeof(SlotBroadcastData));

    int send_len = sendto(broadcastSocket, (char*)frame, (int)frame_len, 0,
        (SOCKADDR*)&broadcastAddr, sizeof(broadcastAddr));

    if (send_len == SOCKET_ERROR) {
        printf("发送广播失败，错误代码：%d\n", WSAGetLastError());
        free(frame);
        return -3;
    }

    printf("[UDP广播] 时隙号：%d，发送长度：%d字节\n",
        slot_number, send_len);

    free(frame);
    return 0;
}

int send_business_data(uint16_t slot_number) {
    if (businessSocket == INVALID_SOCKET) {
        printf("业务Socket未初始化，无法发送数据\n");
        return -1;
    }

    uint8_t slot_data[SLOT_DATA_LENGTH];
    generate_test_slot_data(slot_data);

    printf("[业务数据] 时隙号：%d，发送完整98字节数据：", slot_number);
    for (int i = 0; i < SLOT_DATA_LENGTH; i++) {
        printf("%02X ", slot_data[i]);
        if ((i + 1) % 16 == 0) {
            printf("\n[业务数据]                  ");
        }
    }
    printf("\n");

    int send_len = sendto(businessSocket, (char*)slot_data, SLOT_DATA_LENGTH, 0,
        (SOCKADDR*)&businessAddr, sizeof(businessAddr));

    if (send_len == SOCKET_ERROR) {
        printf("发送业务数据失败，错误代码：%d\n", WSAGetLastError());
        return -2;
    }

    printf("[业务数据] 时隙号：%d，发送长度：%d字节\n", slot_number, send_len);
    return 0;
}

void receive_arm_responses() {
    char buffer[BUFFER_SIZE];
    SOCKADDR_IN arm_response_addr;
    int addr_len = sizeof(arm_response_addr);

    while (1) {
        u_long mode = 1;
        ioctlsocket(receiveSocket, FIONBIO, &mode);

        int recv_len = recvfrom(receiveSocket, buffer, BUFFER_SIZE, 0,
            (SOCKADDR*)&arm_response_addr, &addr_len);

        if (recv_len > 0) {
            if (recv_len >= 3) {
                uint8_t frame_function = buffer[0];
                uint16_t frame_length = ntohs(*(uint16_t*)(buffer + 1));

                if (frame_function == FRAME_FUNC_SLOT_RESPONSE && recv_len >= 3 + frame_length) {
                    SlotResponseData* response = (SlotResponseData*)(buffer + 3);
                    uint8_t slot_number = response->slot_number;

                    printf("[ARM响应] 来自：%s:%d，时隙号：%d，ARM ID：%s\n",
                        inet_ntoa(arm_response_addr.sin_addr),
                        ntohs(arm_response_addr.sin_port),
                        slot_number, response->arm_id);
                }
            }
        }
        else if (WSAGetLastError() != WSAEWOULDBLOCK) {
            printf("接收响应失败，错误代码：%d\n", WSAGetLastError());
        }

        Sleep(10);
    }
}

void cleanup(void) {
    if (broadcastSocket != INVALID_SOCKET) {
        closesocket(broadcastSocket);
        broadcastSocket = INVALID_SOCKET;
    }
    if (receiveSocket != INVALID_SOCKET) {
        closesocket(receiveSocket);
        receiveSocket = INVALID_SOCKET;
    }
    if (businessSocket != INVALID_SOCKET) {
        closesocket(businessSocket);
        businessSocket = INVALID_SOCKET;
    }
    WSACleanup();
    printf("UDP广播程序已关闭\n");
}

DWORD WINAPI ResponseReceiveThread(LPVOID lpParam) {
    receive_arm_responses();
    return 0;
}

int main(void) {
    srand((unsigned int)time(NULL));

    if (winsock_init() != 0) {
        system("pause");
        return -1;
    }

    if (create_broadcast_socket() != 0) {
        WSACleanup();
        system("pause");
        return -1;
    }

    if (create_receive_socket() != 0) {
        cleanup();
        system("pause");
        return -1;
    }

    if (create_business_socket() != 0) {
        cleanup();
        system("pause");
        return -1;
    }

    HANDLE hThread = CreateThread(NULL, 0, ResponseReceiveThread, NULL, 0, NULL);
    if (hThread == NULL) {
        printf("创建接收线程失败！错误代码：%d\n", GetLastError());
        cleanup();
        system("pause");
        return -1;
    }

    printf("UDP广播程序已启动\n");
    printf("广播地址：%s:%d\n", BROADCAST_IP, ARM_UDP_PORT);
    printf("接收端口：%d\n", PC_UDP_PORT);
    printf("业务数据目标：192.168.1.2:%d\n", ARM_BUSINESS_PORT);
    printf("广播间隔：%d毫秒\n", BROADCAST_INTERVAL);
    printf("时隙号范围：0-79\n");
    printf("按Ctrl+C停止发送\n\n");

    uint16_t slot_number = 0;

    while (1) {
        broadcast_slot_number(slot_number);
        Sleep(50);
        send_business_data(slot_number);

        slot_number = (slot_number + 1) % 80;

        Sleep(BROADCAST_INTERVAL);
    }

    CloseHandle(hThread);

    cleanup();
    system("pause");
    return 0;
}
