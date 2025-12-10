#ifndef LST_TIMER
#define LST_TIMER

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

#include "../log/log.h"

class util_timer;

struct client_data    // 存储客户端连接的相关信息
{
    sockaddr_in address;  // 客户端地址信息
    int sockfd;           // 客户端socket文件描述符
    util_timer* timer;    // 指向对应定时器的指针
};

class util_timer    // 定时器节点，采用双向链表结构
{
public:
    util_timer() : prev(NULL), next(NULL) {}

public:
    time_t expire;  // 超时时间（绝对时间）

    void (*cb_func)(client_data*);  // 回调函数指针
    client_data* user_data;  // 关联的客户端数据
    util_timer* prev;  // 前向指针
    util_timer* next;  // 后向指针
};

class sort_timer_lst    // 核心定时器管理类
{
private:
    util_timer* head;
    util_timer* tail;

private:
    void add_timer(util_timer* timer, util_timer* lst_head);  // 用于内部插入操作

public:
    sort_timer_lst();
    ~sort_timer_lst();
    // 升序排列：按超时时间从小到大排列，便于快速找到最早超时的定时器
    void add_timer(util_timer* timer);  // 添加定时器（按超时时间升序）
    void adjust_timer(util_timer* timer);  // 调整定时器位置（当连接有活动时）
    void del_timer(util_timer* timer);  // 删除定时器
    void tick();  // 检查并处理超时的定时器
    /****
     * tick()定时器处理流程:
     * 遍历链表，处理所有已超时的定时器
     * 调用回调函数关闭连接
     * 从链表中删除已处理的定时器
     *****/ 
};

class Utils    // 封装了服务器常用的功能
{
public:
    static int* u_pipefd;
    sort_timer_lst m_timer_lst;
    static int u_epollfd;
    int m_TIMESLOT;  // 时间片；时段；时槽
    /****
     * 使用SIGALRM信号触发定时检查
     * 通过管道将信号事件传递到主循环
     * timer_handler()：重置定时器，不断触发SIGALRM
     * ****/
    
public:
    Utils() {}
    ~Utils() {}

    void init(int timeslot);

    //对文件描述符设置非阻塞
    int setnonblocking(int fd);

    //将内核事件表注册读事件，ET模式，选择开启EPOLLONESHOT
    void addfd(int epollfd, int fd, bool one_shot, int TRIGMode);

    //信号处理函数
    static void sig_handler(int sig);

    //设置信号函数
    void addsig(int sig, void(handler)(int), bool restart = true);

    //定时处理任务，重新定时以不断触发SIGALRM信号
    void timer_handler();

    void show_error(int connfd, const char* info);
};

void cb_func(client_data* user_data);
/****
 * 回调机制
 * 关闭客户端连接
 * 从epoll中删除
 * 释放相关资源
 * ****/

#endif