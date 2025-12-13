// #ifndef LST_TIMER
// #define LST_TIMER

// #include <unistd.h>
// #include <signal.h>
// #include <sys/types.h>
// #include <sys/epoll.h>
// #include <fcntl.h>
// #include <sys/socket.h>
// #include <netinet/in.h>
// #include <arpa/inet.h>
// #include <assert.h>
// #include <sys/stat.h>
// #include <string.h>
// #include <pthread.h>
// #include <stdio.h>
// #include <stdlib.h>
// #include <sys/mman.h>
// #include <stdarg.h>
// #include <errno.h>
// #include <sys/wait.h>
// #include <sys/uio.h>
// #include <time.h>

// #include "../log/log.h"

// class util_timer;

// struct client_data    // 存储客户端连接的相关信息
// {
//     sockaddr_in address;  // 客户端地址信息
//     int sockfd;           // 客户端socket文件描述符
//     util_timer* timer;    // 指向对应定时器的指针
// };

// class util_timer    // 定时器节点，采用双向链表结构
// {
// public:
//     util_timer() : prev(NULL), next(NULL) {}

// public:
//     time_t expire;  // 超时时间（绝对时间）

//     void (*cb_func)(client_data*);  // 回调函数指针
//     client_data* user_data;  // 关联的客户端数据
//     util_timer* prev;  // 前向指针
//     util_timer* next;  // 后向指针
// };

// class sort_timer_lst    // 核心定时器管理类
// {
// private:
//     util_timer* head;
//     util_timer* tail;

// private:
//     void add_timer(util_timer* timer, util_timer* lst_head);  // 用于内部插入操作

// public:
//     sort_timer_lst();
//     ~sort_timer_lst();
//     // 升序排列：按超时时间从小到大排列，便于快速找到最早超时的定时器
//     void add_timer(util_timer* timer);  // 添加定时器（按超时时间升序）
//     void adjust_timer(util_timer* timer);  // 调整定时器位置（当连接有活动时）
//     void del_timer(util_timer* timer);  // 删除定时器
//     void tick();  // 检查并处理超时的定时器
//     /****
//      * tick()定时器处理流程:
//      * 遍历链表，处理所有已超时的定时器
//      * 调用回调函数关闭连接
//      * 从链表中删除已处理的定时器
//      *****/ 
// };

// class Utils    // 封装了服务器常用的功能
// {
// public:
//     static int* u_pipefd;
//     sort_timer_lst m_timer_lst;
//     static int u_epollfd;
//     int m_TIMESLOT;  // 时间片；时段；时槽
//     /****
//      * 使用SIGALRM信号触发定时检查
//      * 通过管道将信号事件传递到主循环
//      * timer_handler()：重置定时器，不断触发SIGALRM
//      * ****/
    
// public:
//     Utils() {}
//     ~Utils() {}

//     void init(int timeslot);

//     //对文件描述符设置非阻塞
//     int setnonblocking(int fd);

//     //将内核事件表注册读事件，ET模式，选择开启EPOLLONESHOT
//     void addfd(int epollfd, int fd, bool one_shot, int TRIGMode);

//     //信号处理函数
//     static void sig_handler(int sig);

//     //设置信号函数
//     void addsig(int sig, void(handler)(int), bool restart = true);

//     //定时处理任务，重新定时以不断触发SIGALRM信号
//     void timer_handler();

//     void show_error(int connfd, const char* info);
// };

// void cb_func(client_data* user_data);
// /****
//  * 回调机制
//  * 关闭客户端连接
//  * 从epoll中删除
//  * 释放相关资源
//  * ****/

// #endif

#ifndef LST_TIMER_H
#define LST_TIMER_H

#include <unistd.h>
#include <signal.h>
#include <sys/types.h>
#include <sys/epoll.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <assert.h>
#include <sys/stat.h>
#include <string.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <stdarg.h>
#include <errno.h>
#include <sys/wait.h>
#include <sys/uio.h>
#include <time.h>
#include <vector>
#include <mutex>
#include <algorithm>
#include "../log/log.h"

// forward
class util_timer;

// 保留 client_data 定义（与原作者兼容）
struct client_data
{
    sockaddr_in address;
    int sockfd;
    util_timer* timer;
};

// 保留 util_timer 的主要字段（兼容外部引用）
typedef void (*timer_cb_func)(client_data*);

struct util_timer
{
    time_t expire;          // 绝对时间（epoch seconds）
    timer_cb_func cb_func;  // 回调
    client_data* user_data; // 绑定的 client_data

    // intrusive 链表指针（槽内链表）
    util_timer* prev;
    util_timer* next;

    // 时间轮字段
    int slot;       // 所在槽号
    int rotation;   // 还需绕轮数

    util_timer()
        : expire(0), cb_func(nullptr), user_data(nullptr),
          prev(nullptr), next(nullptr), slot(-1), rotation(0) {}
};

// 时间轮类（对外保持类名 sort_timer_lst）
class sort_timer_lst
{
public:
    // wheel_size: 槽数 (例如 512), interval: 每槽对应秒数（必须和 Utils::m_TIMESLOT 对齐）
    sort_timer_lst(int wheel_size = 512, int interval = 1);
    ~sort_timer_lst();

    // 对外接口（与原作者保持名称）
    void add_timer(util_timer* timer);
    void adjust_timer(util_timer* timer);
    void del_timer(util_timer* timer);
    void tick();

    // 禁止拷贝
    sort_timer_lst(const sort_timer_lst&) = delete;
    sort_timer_lst& operator=(const sort_timer_lst&) = delete;

private:
    int m_wheel_size;
    int m_interval;
    std::vector<util_timer*> m_slots;     // 槽头链表
    std::vector<std::mutex> m_slot_mutex; // 每槽锁
    int m_cur_slot;
    time_t m_start_time;
};

// Utils 类（包含在这个文件以保持和原作者结构一致）
class Utils
{
public:
    Utils();
    ~Utils();

    void init(int timeslot); // 初始化 TIMESLOT（会创建时间轮）

    // 对文件描述符设置非阻塞
    int setnonblocking(int fd);

    // 将内核事件表注册读事件，ET模式，选择开启EPOLLONESHOT
    void addfd(int epollfd, int fd, bool one_shot, int TRIGMode);

    // 信号处理函数（写到 pipe）
    static void sig_handler(int sig);

    // 设置信号函数
    void addsig(int sig, void(handler)(int), bool restart = true);

    // 定时处理任务（由主线程调用）——会调用时间轮的 tick()
    void timer_handler();

    // 发送错误给客户端并关闭
    void show_error(int connfd, const char* info);

public:
    static int* u_pipefd;   // 信号管道
    sort_timer_lst* m_timer_lst; // 指向时间轮（动态分配，init 中构造）
    static int u_epollfd;   // epoll fd 全局可用
    int m_TIMESLOT;         // timeslot（秒）
};

void cb_func(client_data* user_data); // 兼容原作者的回调声明

#endif // LST_TIMER_H
