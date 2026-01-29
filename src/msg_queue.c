#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <pthread.h>
#include <string.h>
#include <stdint.h>
#include <sys/time.h>
#include "../include/msg_queue.h"

// 消息队列结构体
typedef struct {
    NetMsg_S msg_buf[MSG_QUEUE_MAX_SIZE]; // 队列的消息缓冲区
    int front; // 队头：出队索引
    int rear; // 队尾：入队索引
    int msg_num; // 当前队列中的消息数
    pthread_mutex_t mutex; // 互斥锁：保护队列的所有操作
    pthread_cond_t cond; // 条件变量：队列非空唤醒、队列非满唤醒
    volatile int exit_flag; // 退出标志，用于通知线程退出
} MsgQueue_S;

// 定义全局消息队列：所有线程的通信总线
static MsgQueue_S g_net_msg_queue;

/**
 * @brief 初始化消息队列
 */
void msg_queue_init(void)
{
    memset(&g_net_msg_queue, 0, sizeof(MsgQueue_S));
    g_net_msg_queue.front = 0;
    g_net_msg_queue.rear = 0;
    g_net_msg_queue.msg_num = 0;
    g_net_msg_queue.exit_flag = 0;
    // 初始化互斥锁+条件变量，默认属性即可
    pthread_mutex_init(&g_net_msg_queue.mutex, NULL);
    pthread_cond_init(&g_net_msg_queue.cond, NULL);
}

/**
 * @brief 判断消息队列是否已满
 * @param queue 消息队列指针
 * @return int 1已满，0未满
 */
static int msg_queue_is_full(MsgQueue_S *queue)
{
    return (queue->msg_num >= MSG_QUEUE_MAX_SIZE) ? TRUE : FALSE;
}

/**
 * @brief 判断消息队列是否为空
 * @param queue 消息队列指针
 * @return int 1为空，0非空
 */
static int msg_queue_is_empty(MsgQueue_S *queue)
{
    return (queue->msg_num == 0) ? TRUE : FALSE;
}
/**
* @brief 消息入队
* @param queue 消息队列指针
* @param p_msg 待入队的消息指针
* @return int 0成功，-1失败（队列满）
*/
int msg_queue_push(NetMsg_S *p_msg)
{
    if (p_msg == NULL) return -1;

    // 加锁：独占访问队列，线程安全的核心
    pthread_mutex_lock(&g_net_msg_queue.mutex);

    // 判断队列是否满，满则解锁返回失败
    if (msg_queue_is_full(&g_net_msg_queue))
    {
        pthread_mutex_unlock(&g_net_msg_queue.mutex);
        printf("消息队列已满，入队失败！\n");
        return -1;
    }

    // 消息入队：拷贝完整的统一消息结构体到队列
    memcpy(&g_net_msg_queue.msg_buf[g_net_msg_queue.rear], p_msg, sizeof(NetMsg_S));

    // 更新队尾索引
    g_net_msg_queue.rear = (g_net_msg_queue.rear + 1) % MSG_QUEUE_MAX_SIZE;

    // 更新消息数
    g_net_msg_queue.msg_num++;

    // 发送条件变量信号：唤醒休眠的状态机线程
    pthread_cond_signal(&g_net_msg_queue.cond);

    // 解锁：释放队列访问权
    pthread_mutex_unlock(&g_net_msg_queue.mutex);

    return 0;
}

/**
 * @brief 消息队列销毁函数
 */
void msg_queue_destroy(void)
{
    // 设置退出标志，唤醒所有等待的线程
    msg_queue_set_exit();
    
    // 销毁互斥锁
    pthread_mutex_destroy(&g_net_msg_queue.mutex);
    
    // 销毁条件变量
    pthread_cond_destroy(&g_net_msg_queue.cond);
    
    // 重置队列参数
    g_net_msg_queue.front = 0;
    g_net_msg_queue.rear = 0;
    g_net_msg_queue.msg_num = 0;
    g_net_msg_queue.exit_flag = 0;
    memset(g_net_msg_queue.msg_buf, 0, sizeof(g_net_msg_queue.msg_buf));
    
    printf("消息队列已销毁\n");
}

/**
* @brief 设置消息队列退出标志
* @param None
* @return None
*/
void msg_queue_set_exit(void)
{
    pthread_mutex_lock(&g_net_msg_queue.mutex);
    g_net_msg_queue.exit_flag = 1;
    pthread_cond_signal(&g_net_msg_queue.cond); // 唤醒所有等待的线程
    pthread_mutex_unlock(&g_net_msg_queue.mutex);
}

/**
* @brief 消息出队
* @param queue 消息队列指针
* @param p_msg 出队消息缓冲区指针
* @param dst 目标线程类型
* @return int 0成功，-1失败（队列空且退出标志已设置）
*/
int msg_queue_pop(NetMsg_S *p_msg, Msg_Src_E dst)
{
    if (p_msg == NULL) return -1;

    // 加锁：独占访问队列
    pthread_mutex_lock(&g_net_msg_queue.mutex);

    // 循环等待，直到找到匹配的消息或退出
    while (1)
    {
        // 检查退出条件
        if (g_net_msg_queue.exit_flag && msg_queue_is_empty(&g_net_msg_queue))
        {
            pthread_mutex_unlock(&g_net_msg_queue.mutex);
            return -1;
        }

        // 如果队列为空，等待新消息
        if (msg_queue_is_empty(&g_net_msg_queue))
        {
            pthread_cond_wait(&g_net_msg_queue.cond, &g_net_msg_queue.mutex);
            continue;
        }

        // 遍历队列查找匹配目标线程的消息
        int found_index = -1;
        int current = g_net_msg_queue.front;
        
        for (int i = 0; i < g_net_msg_queue.msg_num; i++)
        {
            // 检查消息目标是否匹配
            if (g_net_msg_queue.msg_buf[current].msg_dst == dst || g_net_msg_queue.msg_buf[current].msg_dst == MSG_SRC_NONE)
            {
                found_index = current;
                break;
            }
            
            // 移动到下一个位置（环形缓冲区）
            current = (current + 1) % MSG_QUEUE_MAX_SIZE;
        }

        // 如果找到匹配的消息
        if (found_index != -1)
        {
            // 拷贝消息到输出缓冲区
            memcpy(p_msg, &g_net_msg_queue.msg_buf[found_index], sizeof(NetMsg_S));
            
            // 如果找到的不是队头消息，需要重新排列队列
            if (found_index != g_net_msg_queue.front)
            {
                // 将匹配消息之后的所有消息向前移动一位
                int current = found_index;
                
                while (current != g_net_msg_queue.rear)
                {
                    // 计算下一个位置（环形缓冲区）
                    int next = (current + 1) % MSG_QUEUE_MAX_SIZE;
                    
                    // 如果下一个位置是队尾，则退出循环
                    if (next == g_net_msg_queue.rear)
                    {
                        break;
                    }
                    
                    // 将下一个元素移动到当前位置
                    g_net_msg_queue.msg_buf[current] = g_net_msg_queue.msg_buf[next];
                    current = next;
                }
                
                // 更新队尾索引
                g_net_msg_queue.rear = (g_net_msg_queue.rear - 1 + MSG_QUEUE_MAX_SIZE) % MSG_QUEUE_MAX_SIZE;
            }
            else
            {
                // 如果是队头消息，直接更新队头索引
                g_net_msg_queue.front = (g_net_msg_queue.front + 1) % MSG_QUEUE_MAX_SIZE;
            }
            
            // 更新消息数
            g_net_msg_queue.msg_num--;
            
            // 解锁并返回成功
            pthread_mutex_unlock(&g_net_msg_queue.mutex);
            return 0;
        }
        else
        {
            // 没有找到匹配的消息，等待新消息入队
            pthread_cond_wait(&g_net_msg_queue.cond, &g_net_msg_queue.mutex);
        }
    }
}