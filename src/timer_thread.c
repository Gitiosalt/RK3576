#define _POSIX_C_SOURCE 199309L

#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <pthread.h>
#include <string.h>
#include <stdint.h>
#include <time.h>
#include <stdbool.h>
#include "../include/timer_thread.h"
#include "../include/msg_queue.h"

// 函数声明
static int tmr_table_add_item(Tmr_CtrlReq_S *req);
static int tmr_table_reset_item(Tmr_CtrlReq_S *req);
static int tmr_table_del_item(Tmr_CtrlReq_S *req);
static uint64_t get_sys_ms(void);
static int tmr_report_timeout(Tmr_Item_S tmr_item);

static Tmr_Item_S tmr_table[TMR_TABLE_MAX_CNT]; // 定时器管理表
static pthread_mutex_t tmr_table_mutex; // 定时器表互斥锁
static pthread_cond_t tmr_cond; // 定时器条件变量
static pthread_t tmr_tid; // 定时器线程ID
static Msg_Src_E local_thread = TIMER_THREAD; // 当前线程名称
static bool tmr_thread_running; // 定时器线程运行标志

/**
 * @brief  定时器统一控制接口
 * @param  req: 定时器控制请求参数
 * @return int: 0:成功，-1:失败
 * @note   状态机线程所有定时器操作，均调用该接口，线程安全
 */
int tmr_ctrl_request(Tmr_CtrlReq_S *req)
{
    if (req == NULL || req->tmr_op == TMR_OP_NONE || req->tmr_type == TMR_NONE || req->timeout_ms == 0)
    {
        return -1; // 参数非法
    }

    // 加锁保护定时器表
    pthread_mutex_lock(&tmr_table_mutex);   

    int ret = 0;
    switch(req->tmr_op)
    {
        case TMR_OP_START:
            ret = tmr_table_add_item(req);  // 启动：新增定时器表项
            break;
        case TMR_OP_RESET:
            ret = tmr_table_reset_item(req); // 重置：刷新已有定时器表项
            break;
        case TMR_OP_STOP:
            ret = tmr_table_del_item(req);   // 停止：删除定时器表项
            break;
        default:
            ret = -1;
            break;
    }

    pthread_mutex_unlock(&tmr_table_mutex);
    // 唤醒定时器线程，立即处理控制请求
    pthread_cond_signal(&tmr_cond);
    return ret;
}

// 新增定时器表项
static int tmr_table_add_item(Tmr_CtrlReq_S *req)
{
    // 先检查是否已存在同类型和同对象ID的定时器，存在则转为重置
    for(int i=0; i<TMR_TABLE_MAX_CNT; i++)
    {
        if(tmr_table[i].valid && tmr_table[i].tmr_type == req->tmr_type && tmr_table[i].obj_id == req->obj_id)
        {
            return tmr_table_reset_item(req);
        }
    }

    // 查找空闲表项
    for(int i=0; i<TMR_TABLE_MAX_CNT; i++)
    {
        if(tmr_table[i].valid == false)
        {
            tmr_table[i].valid = true;
            tmr_table[i].tmr_type = req->tmr_type;
            tmr_table[i].obj_id = req->obj_id;
            tmr_table[i].timeout_ms = req->timeout_ms;
            tmr_table[i].remain_ms = req->timeout_ms;
            tmr_table[i].last_tick_ms = get_sys_ms(); // 获取当前系统时间戳(ms)
            return 0;
        }
    }
    return -1; // 定时器表已满
}

// 重置定时器表项
static int tmr_table_reset_item(Tmr_CtrlReq_S *req)
{
    for(int i=0; i<TMR_TABLE_MAX_CNT; i++)
    {
        if(tmr_table[i].valid && tmr_table[i].tmr_type == req->tmr_type && tmr_table[i].obj_id == req->obj_id) // 找到匹配定时器
        {
            tmr_table[i].remain_ms = req->timeout_ms; // 重置剩余时长
            tmr_table[i].last_tick_ms = get_sys_ms(); // 刷新时间戳
            return 0;
        }
    }
    return -1; // 定时器不存在，重置失败
}

// 删除定时器表项
static int tmr_table_del_item(Tmr_CtrlReq_S *req)
{
    for(int i=0; i<TMR_TABLE_MAX_CNT; i++)
    {
        if(tmr_table[i].valid && tmr_table[i].tmr_type == req->tmr_type && tmr_table[i].obj_id == req->obj_id)
        {
            memset(&tmr_table[i], 0, sizeof(Tmr_Item_S)); // 置为无效
            tmr_table[i].valid = false;
            return 0;
        }
    }
    return -1; // 定时器不存在，删除失败
}

/**
 * @brief  删除所有定时器
 * @return int: 0:成功，-1:失败
 * @note   线程安全，会删除所有有效的定时器表项
 */
int tmr_delete_all(void)
{
    // 加锁保护定时器表
    pthread_mutex_lock(&tmr_table_mutex);
    
    int deleted_count = 0;
    for(int i=0; i<TMR_TABLE_MAX_CNT; i++)
    {
        if(tmr_table[i].valid == true)
        {
            memset(&tmr_table[i], 0, sizeof(Tmr_Item_S)); // 置为无效
            tmr_table[i].valid = false;
            deleted_count++;
        }
    }
    
    pthread_mutex_unlock(&tmr_table_mutex);
    
    // 唤醒定时器线程，立即处理
    pthread_cond_signal(&tmr_cond);
    
    printf("[定时器] 删除所有定时器完成，共删除 %d 个有效定时器\n", deleted_count);
    return 0;
}

/**
 * @brief  获取系统毫秒级时间戳
 * @return uint64_t: 当前系统时间戳(ms)
 * @note   基于CLOCK_MONOTONIC，单调递增，不受系统时间修改影响，定时器专用
 */
static uint64_t get_sys_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/**
 * @brief  定时器超时事件上报
 * @param  tmr_item: 超时的定时器项
 * @return int: 0:成功，-1:失败
 * @note   只上报事件，不处理任何协议状态逻辑，严格解耦
 */
static int tmr_report_timeout(Tmr_Item_S tmr_item)
{
    // 初始化统一消息结构体
    NetMsg_S msg;
    memset(&msg, 0, sizeof(NetMsg_S));

    // 填充消息头
    msg.msg_src    = TIMER_THREAD;
    msg.msg_type   = Msg_TmrTimeout; 
    msg.msg_src    = local_thread; 
    msg.msg_dst    = STATE_MACHINE_THREAD; // 默认只向状态机线程上报超时事件

    // 填充消息载荷
    Msg_TmrTimeout_S tmr_timeout_msg;
    memset(&tmr_timeout_msg, 0, sizeof(Msg_TmrTimeout_S));
    tmr_timeout_msg.tmr_type = tmr_item.tmr_type;
    tmr_timeout_msg.obj_id   = tmr_item.obj_id;

    memcpy(msg.data_buf, &tmr_timeout_msg, sizeof(Msg_TmrTimeout_S));
    msg.data_len = sizeof(Msg_TmrTimeout_S);
    printf("[定时器] 上报超时事件: 定时器类型 %d, 对象ID %d\n", tmr_timeout_msg.tmr_type, tmr_timeout_msg.obj_id);

    // 发送到全局消息队列
    return msg_queue_push(&msg);
}

/**
 * @brief  定时器线程主体函数 - 统一管理所有协议定时器
 * @param  arg: 线程入参，NULL即可
 * @return void*: 线程返回值
 * @note   实现三大核心工作：接收控制请求、维护定时器表+超时检测、上报超时事件
 */
void *thread_timer_main(void *arg)
{
    uint64_t cur_tick_ms = 0;
    uint64_t delta_ms = 0;
    struct timespec wait_ts;
    int ret = 0;

    printf("定时器线程启动\n");
    tmr_thread_running = true;

    // 定时器线程主循环：永不退出
    while(tmr_thread_running)
    {
        // 加锁保护定时器表
        pthread_mutex_lock(&tmr_table_mutex);

        // 获取当前系统时间戳
        cur_tick_ms = get_sys_ms();

        // 遍历定时器表，更新剩余时长 + 超时检测
        for(int i=0; i<TMR_TABLE_MAX_CNT; i++)
        {
            if(tmr_table[i].valid == true)
            {
                // 计算从上一次更新到现在的流逝时间
                delta_ms = cur_tick_ms - tmr_table[i].last_tick_ms;
                if(delta_ms > 0)
                {
                    // 更新定时器剩余时长
                    if(tmr_table[i].remain_ms > delta_ms)
                    {
                        tmr_table[i].remain_ms -= delta_ms;
                        tmr_table[i].last_tick_ms = cur_tick_ms;
                    }
                    else
                    {
                        // 定时器超时
                        tmr_table[i].remain_ms = 0;
                        // 上报超时事件到状态机
                        tmr_report_timeout(tmr_table[i]);
                        // 超时后自动失效，从定时器表中删除
                        tmr_table[i].valid = false;
                        printf("[定时器] 定时器超时：类型=%d, 节点ID=%d\n", tmr_table[i].tmr_type, tmr_table[i].obj_id);
                    }
                }
            }
        }

        // 3. 设置休眠时间，精准节拍 TMR_TICK_INTERVAL_MS ms，非忙等，降低CPU占用
        clock_gettime(CLOCK_MONOTONIC, &wait_ts);
        wait_ts.tv_nsec += TMR_TICK_INTERVAL_MS * 1000000;
        if(wait_ts.tv_nsec >= 1000000000)
        {
            wait_ts.tv_sec += 1;
            wait_ts.tv_nsec -= 1000000000;
        }

        // 休眠+等待控制请求，有请求则立即唤醒，无请求则休眠指定时长
        ret = pthread_cond_timedwait(&tmr_cond, &tmr_table_mutex, &wait_ts);
        pthread_mutex_unlock(&tmr_table_mutex);
    }

    printf("[定时器] 退出！\n");
    pthread_exit(NULL);
    return NULL;
}

/**
 * @brief  定时器模块初始化：创建定时器线程，初始化资源
 * @return int: 0:成功，-1:失败
 */
int timer_init(void)
{
    pthread_attr_t attr;

    // 初始化定时器表：全部置为无效
    memset(tmr_table, 0, sizeof(tmr_table));
    for(int i=0; i<TMR_TABLE_MAX_CNT; i++)
    {
        tmr_table[i].valid = false;
    }

    // 初始化互斥锁和条件变量
    pthread_mutex_init(&tmr_table_mutex, NULL);
    pthread_cond_init(&tmr_cond, NULL);

    // 创建定时器线程
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    if(pthread_create(&tmr_tid, &attr, thread_timer_main, NULL) != 0)
    {
        printf("[定时器] 创建线程失败！\n");
        return -1;
    }
    pthread_attr_destroy(&attr);

    return 0;
}

/**
 * @brief  定时器模块销毁：释放资源
 */
void timer_destroy(void)
{
    tmr_thread_running = false;
    pthread_cond_signal(&tmr_cond);
    usleep(100000);
    pthread_mutex_destroy(&tmr_table_mutex);
    pthread_cond_destroy(&tmr_cond);
}