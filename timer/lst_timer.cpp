// #include "lst_timer.h"
// #include "../http/http_conn.h"

// sort_timer_lst::sort_timer_lst()
// {
//     head = NULL;
//     tail = NULL;
// }

// sort_timer_lst::~sort_timer_lst()
// {
//     util_timer* tmp = head;
//     while (tmp)
//     {
//         head = head -> next;
//         delete tmp;
//         tmp = head;
//     }
// }

// void sort_timer_lst::add_timer(util_timer* timer, util_timer* lst_head)  // 私有函数
// {
//     util_timer* prev = lst_head;         // 从指定节点开始，从lst_head开始向后遍历
//     util_timer* tmp = prev->next;        // 检查下一个节点
//     while (tmp)
//     {
//         if(timer->expire < tmp->expire)  // 找到第一个超时时间比新定时器晚的节点
//         {
//             prev->next = timer;          // 找到插入位置，插入到该节点之前
//             timer->next = tmp;
//             tmp->prev = timer;
//             timer->prev = prev;
//             break;
//         }   
//         prev = tmp;                      // 继续向后查找
//         tmp = tmp->next;
//     }
//     if(!tmp)                             // 如果遍历到末尾，则插入到链表尾部
//     {
//         prev->next = timer;
//         timer->prev = prev;
//         timer->next = NULL;
//         tail = timer;                    // 更新尾指针
//     }
// }

// void sort_timer_lst::add_timer(util_timer* timer)  // 公开的添加定时器接口
// {
//     if(!timer) return;                  // 空指针检查
//     if(!head)                           // 情况1：链表为空
//     {
//         head = tail = timer;            // 头尾都指向新节点
//         return;
//     }
//     if(timer->expire < head->expire)    // 情况2：新定时器比头节点还早
//     {
//         timer->next = head;             // 插入到链表头部
//         head->prev = timer;
//         head = timer;
//         return;
//     }
//     add_timer(timer, head);             // 情况3：调用私有函数插入到合适位置
// }


// // 调整定时器位置（当客户端有活动(数据收发)时，延长其超时时间，将定时器移到更晚的位置）
// void sort_timer_lst::adjust_timer(util_timer* timer)
// {
//     if(!timer) return;
//     util_timer* tmp = timer->next;
//     // 如果：1.没有下一个节点 或 2.当前节点仍然比下一个节点早，则不需要调整
//     if(!tmp || (timer->expire < tmp->expire)) return;
//     if(timer == head)                      // 情况1：调整的是头节点
//     {
//         head = head->next;                 // 移除头节点
//         head->prev = NULL;
//         timer->next = NULL;
//         add_timer(timer, head);            // 重新插入
//     }
//     else                                   // 情况2：调整中间节点
//     {
//         timer->prev->next = timer->next;   // 从链表中取出timer
//         timer->next->prev = timer->prev;
//         add_timer(timer, timer->next);     // 重新插入
//     }
// }

// // 从链表中删除定时器
// void sort_timer_lst::del_timer(util_timer* timer)
// {
//     if(!timer) return;
//     if(timer == head && timer == tail)  // 情况1：链表中只有一个节点
//     {
//         delete timer;
//         head = NULL;
//         tail = NULL;
//         return;
//     }
//     if(timer == head)                   // 情况2：删除头节点
//     {
//         head = head->next;
//         head->prev = NULL;
//         delete timer;
//         return;
//     }
//     if(timer == tail)                   // 情况3：删除尾节点
//     {
//         tail = tail->prev;
//         tail->next = NULL;
//         delete timer;
//         return;
//     }                                   // 处理了所有边界情况（头节点、尾节点、唯一节点）
//     timer->prev->next = timer->next;    // 情况4：删除中间节点
//     timer->next->prev = timer->prev;
//     delete timer;
// }

// // 检查并处理所有超时的定时器，升序链表tick()只需检查链表头部，效率高
// void sort_timer_lst::tick()
// {
//     if(!head) return;                    // 空链表直接返回
    
//     time_t cur = time(NULL);             // 获取当前时间
//     util_timer* tmp = head;              // 从头节点开始检查（链表是升序排列的）
//     while (tmp)                          // 只要节点超时，就执行回调并删除
//     {                                    // 遇到第一个未超时的节点就停止（因为后面的更晚）
//         if(cur < tmp->expire)            // 当前时间 < 超时时间
//         {
//             break;                       // 还没超时，停止检查
//         }
//         tmp->cb_func(tmp->user_data);    // 执行回调函数（通常是关闭连接）
//         head = tmp->next;                // 从链表中移除已处理的定时器
//         if(head)
//         {
//             head->prev = NULL;
//         }
//         delete tmp;                      // 释放内存
//         tmp = head;                      // 继续检查下一个
//     }
// }

// void Utils::init(int timeslot)
// {
//     m_TIMESLOT = timeslot;
// }

// //对文件描述符设置非阻塞(配合epoll的ET模式使用，必须非阻塞)
// int Utils::setnonblocking(int fd)
// {
//     int old_option = fcntl(fd, F_GETFL);       // 1. 获取当前文件状态标志
//     int new_option = old_option | O_NONBLOCK;  // 2. 添加非阻塞标志
//     fcntl(fd, F_SETFL, new_option);            // 3. 设置新的标志
//     return old_option;                         // 4. 返回原来的标志（便于恢复）
// }

// // 将内核事件表注册读事件，ET模式，选择开启EPOLLONESHOT(向epoll注册文件描述符)
// void Utils::addfd(int epollfd, int fd, bool one_shot, int TRIGMode)
// {
//     epoll_event event;
//     event.data.fd = fd;  // 事件关联的文件描述符

//     if(1 == TRIGMode)
//         event.events = EPOLLIN | EPOLLET | EPOLLRDHUP;  // ET模式
//     else
//         event.events = EPOLLIN | EPOLLRDHUP;            // LT模式

//     if(one_shot)
//         event.events |= EPOLLONESHOT;    // 添加EPOLLONESHOT标志
    
//     epoll_ctl(epollfd, EPOLL_CTL_ADD, fd, &event);      // 注册到epoll
//     setnonblocking(fd);    // 设置为非阻塞
// }

// // 信号处理函数(信号处理机制)
// void Utils::sig_handler(int sig)
// {
//     //为保证函数的可重入性，保留原来的errno
//     int save_errno = errno;                  // 保存errno（可重入性）
//     int msg = sig;                           // 信号值作为消息
//     send(u_pipefd[1], (char*)&msg, 1, 0);    // 通过管道发送信号值
//     errno = save_errno;                      // 恢复errno
// }

// //设置信号函数
// void Utils::addsig(int sig, void(handler)(int), bool restart)
// {
//     /****
//      * 关键设计：信号统一事件源
//      * 问题：信号处理函数中不能调用非异步安全函数
//      * 解决方案：通过管道将信号传递到主循环
//      * 流程：信号 → 管道 → epoll监控管道可读 → 主循环处理
//      * 参数说明：
//      * SA_RESTART：被信号中断的系统调用自动重启
//      * sigfillset(&sa.sa_mask)：在处理当前信号时，阻塞所有其他信号
//      * ****/
//     struct sigaction sa;
//     memset(&sa, '\0', sizeof(sa));
//     sa.sa_handler = handler;                  // 设置处理函数
//     if(restart)
//         sa.sa_flags |= SA_RESTART;            // 设置自动重启系统调用
//     sigfillset(&sa.sa_mask);                  // 阻塞所有其他信号
//     assert(sigaction(sig, &sa, NULL) != -1);  // 注册信号处理器
// }

// // 定时处理任务，重新定时以不断触发SIGALRM信号
// void Utils::timer_handler()
// {
//     m_timer_lst.tick();    // 1. 处理超时的定时器
//     alarm(m_TIMESLOT);     // 2. 重新设置定时器，重新设置alarm(m_TIMESLOT)，在m_TIMESLOT秒后再次触发SIGALRM
// }                          // 3.形成周期性定时检查
// /**周期性触发流程：
//  * SIGALRM信号 → sig_handler() → 管道 → epoll → timer_handler()
//  *    ↑                                          |
//  *    |                                          ↓
//  *    +----------------------------------- alarm()重新设置
//  */

// //向客户端发送错误信息并关闭连接(服务器出错时通知客户端,然后立即关闭连接)
// void Utils::show_error(int connfd, const char* info)
// {
//     send(connfd, info, strlen(info), 0);    // 发送错误信息
//     close(connfd);                          // 关闭连接
// }

// // 静态成员变量和回调函数
// int* Utils::u_pipefd = 0;
// int Utils::u_epollfd = 0;

// class Utils;
// // 定时器回调函数
// void cb_func(client_data* user_data)
// {
//     epoll_ctl(Utils::u_epollfd, EPOLL_CTL_DEL, user_data->sockfd, 0);  // 1. 从epoll监控中移除
//     assert(user_data);
//     close(user_data->sockfd);   // 2. 关闭socket
//     http_conn::m_user_count--;  // 3. 用户计数减一
// }

#include "lst_timer.h"
#include "../http/http_conn.h" // for http_conn::m_user_count in cb_func
#include <cassert>
#include <ctime>
#include <vector>
#include <unistd.h> // close
#include <iostream>

// ---------- 辅助函数 ----------
static void calc_slot_rotation(time_t expire, time_t now, int interval, int wheel_size,
                               int &rotation, int &slot, int cur_slot)
{
    long diff = (long)(expire - now);
    if (diff < 0) diff = 0;
    int ticks = (int)(diff / interval);
    rotation = ticks / wheel_size;
    int ts = ticks % wheel_size;
    slot = (cur_slot + ts) % wheel_size;
}

static void insert_timer_into_slot(util_timer*& slot_head, util_timer* timer)
{
    if (!slot_head)
    {
        slot_head = timer;
        timer->prev = timer->next = nullptr;
    }
    else
    {
        timer->next = slot_head;
        slot_head->prev = timer;
        timer->prev = nullptr;
        slot_head = timer;
    }
}

static void unlink_timer_from_slot(util_timer*& slot_head, util_timer* timer)
{
    if (!slot_head || !timer) return;
    if (timer == slot_head)
    {
        slot_head = timer->next;
        if (slot_head) slot_head->prev = nullptr;
        timer->next = timer->prev = nullptr;
        return;
    }
    if (timer->prev) timer->prev->next = timer->next;
    if (timer->next) timer->next->prev = timer->prev;
    timer->prev = timer->next = nullptr;
}

// ---------- sort_timer_lst ----------

sort_timer_lst::sort_timer_lst(int wheel_size, int interval)
    : m_wheel_size(wheel_size), m_interval(interval),
      m_slots(wheel_size, nullptr), m_slot_mutex(wheel_size),
      m_cur_slot(0)
{
    m_start_time = time(nullptr);
}

sort_timer_lst::~sort_timer_lst()
{
    for (int i = 0; i < m_wheel_size; ++i)
    {
        std::lock_guard<std::mutex> lock(m_slot_mutex[i]);
        util_timer* t = m_slots[i];
        while (t)
        {
            util_timer* next = t->next;
            if (t->user_data) t->user_data->timer = nullptr;
            delete t;
            t = next;
        }
        m_slots[i] = nullptr;
    }
}

void sort_timer_lst::add_timer(util_timer* timer)
{
    if (!timer) return;
    time_t now = time(nullptr);

    int rotation = 0;
    int slot = 0;
    calc_slot_rotation(timer->expire, now, m_interval, m_wheel_size, rotation, slot, m_cur_slot);

    timer->rotation = rotation;
    timer->slot = slot;

    {
        std::lock_guard<std::mutex> lock(m_slot_mutex[slot]);
        insert_timer_into_slot(m_slots[slot], timer);
        if (timer->user_data) timer->user_data->timer = timer;
    }
}

void sort_timer_lst::del_timer(util_timer* timer)
{
    if (!timer) return;

    int slot = timer->slot;
    if (slot < 0 || slot >= m_wheel_size)
    {
        for (int i = 0; i < m_wheel_size; ++i)
        {
            std::lock_guard<std::mutex> lock(m_slot_mutex[i]);
            util_timer* p = m_slots[i];
            while (p)
            {
                if (p == timer)
                {
                    unlink_timer_from_slot(m_slots[i], timer);
                    if (timer->user_data) timer->user_data->timer = nullptr;
                    delete timer;
                    return;
                }
                p = p->next;
            }
        }
        return;
    }

    {
        std::lock_guard<std::mutex> lock(m_slot_mutex[slot]);
        util_timer* p = m_slots[slot];
        bool found = false;
        while (p)
        {
            if (p == timer)
            {
                unlink_timer_from_slot(m_slots[slot], timer);
                found = true;
                break;
            }
            p = p->next;
        }
        if (found)
        {
            if (timer->user_data) timer->user_data->timer = nullptr;
            delete timer;
        }
    }
}

void sort_timer_lst::adjust_timer(util_timer* timer)
{
    if (!timer) return;

    int old_slot = timer->slot;
    time_t now = time(nullptr);
    int new_rotation = 0, new_slot = 0;
    calc_slot_rotation(timer->expire, now, m_interval, m_wheel_size, new_rotation, new_slot, m_cur_slot);

    timer->rotation = new_rotation;
    timer->slot = new_slot;

    if (new_slot == old_slot) return;

    int first = std::min(old_slot, new_slot);
    int second = std::max(old_slot, new_slot);

    std::unique_lock<std::mutex> lock1(m_slot_mutex[first], std::defer_lock);
    std::unique_lock<std::mutex> lock2(m_slot_mutex[second], std::defer_lock);
    std::lock(lock1, lock2);

    unlink_timer_from_slot(m_slots[old_slot], timer);
    insert_timer_into_slot(m_slots[new_slot], timer);
}

void sort_timer_lst::tick()
{
    int idx = m_cur_slot;

    std::vector<std::pair<timer_cb_func, client_data*>> to_call;
    {
        std::lock_guard<std::mutex> lock(m_slot_mutex[idx]);
        util_timer* p = m_slots[idx];
        while (p)
        {
            util_timer* next = p->next;
            if (p->rotation > 0)
            {
                p->rotation--;
            }
            else
            {
                unlink_timer_from_slot(m_slots[idx], p);
                if (p->user_data) p->user_data->timer = nullptr;

                timer_cb_func cb = p->cb_func;
                client_data* ud = p->user_data;

                to_call.emplace_back(cb, ud);

                delete p;
            }
            p = next;
        }
    }

    for (auto &it : to_call)
    {
        timer_cb_func cb = it.first;
        client_data* ud = it.second;
        if (cb) cb(ud);
    }

    m_cur_slot = (m_cur_slot + 1) % m_wheel_size;
}

// ---------- Utils implementation ----------
int* Utils::u_pipefd = 0;
int Utils::u_epollfd = 0;

Utils::Utils()
    : m_timer_lst(nullptr), m_TIMESLOT(1)
{
}

Utils::~Utils()
{
    if (m_timer_lst) { delete m_timer_lst; m_timer_lst = nullptr; }
}

void Utils::init(int timeslot)
{
    m_TIMESLOT = timeslot;
    // 默认使用 512 槽，可根据需要调整
    if (m_timer_lst) { delete m_timer_lst; m_timer_lst = nullptr; }
    m_timer_lst = new sort_timer_lst(512, m_TIMESLOT);
}

//对文件描述符设置非阻塞
int Utils::setnonblocking(int fd)
{
    int old_option = fcntl(fd, F_GETFL);
    int new_option = old_option | O_NONBLOCK;
    fcntl(fd, F_SETFL, new_option);
    return old_option;
}

// 将内核事件表注册读事件
void Utils::addfd(int epollfd, int fd, bool one_shot, int TRIGMode)
{
    epoll_event event;
    event.data.fd = fd;

    if (1 == TRIGMode)
        event.events = EPOLLIN | EPOLLET | EPOLLRDHUP;
    else
        event.events = EPOLLIN | EPOLLRDHUP;

    if (one_shot)
        event.events |= EPOLLONESHOT;

    epoll_ctl(epollfd, EPOLL_CTL_ADD, fd, &event);
    setnonblocking(fd);
}

// 信号处理函数（写信号到管道）
void Utils::sig_handler(int sig)
{
    int save_errno = errno;
    int msg = sig;
    send(u_pipefd[1], (char*)&msg, 1, 0);
    errno = save_errno;
}

// 设置信号函数
void Utils::addsig(int sig, void(handler)(int), bool restart)
{
    struct sigaction sa;
    memset(&sa, '\0', sizeof(sa));
    sa.sa_handler = handler;
    if (restart)
        sa.sa_flags |= SA_RESTART;
    sigfillset(&sa.sa_mask);
    assert(sigaction(sig, &sa, NULL) != -1);
}

// timer_handler（由主线程调用）
void Utils::timer_handler()
{
    if (m_timer_lst) m_timer_lst->tick();
    alarm(m_TIMESLOT);
}

// show_error
void Utils::show_error(int connfd, const char* info)
{
    send(connfd, info, strlen(info), 0);
    close(connfd);
}

// cb_func（兼容原作者语义）
void cb_func(client_data* user_data)
{
    if (!user_data) return;
    epoll_ctl(Utils::u_epollfd, EPOLL_CTL_DEL, user_data->sockfd, 0);
    assert(user_data);
    close(user_data->sockfd);
    if (http_conn::m_user_count > 0)
        http_conn::m_user_count--;
}
