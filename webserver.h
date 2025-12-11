#ifndef WEBSERVER_H
#define WEBSERVER_H

#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <errno.h>
#include <cassert>
#include <sys/epoll.h>

#include "./threadpool/threadpool.h"
#include "./http/http_conn.h"

const int MAX_FD = 65536;            // 最大文件描述符数量
const int MAX_EVENT_NUMBER = 10000;  // epoll 最大监听事件数
const int TIMESLOT = 5;              // 最小超时单位

class WebServer
{
public:
    // 基础
    int m_port;         // 监听端口
    char* m_root;       // 根目录路径（静态资源）
    int m_log_write;    // 日志写入方式（同步or异步）
    int m_close_log;    // 是否关闭日志
    int m_actormodel;   // 模型选择：Reactor 或 Proactor

    int m_pipefd[2];    // 管道，用于统一事件源（信号处理）
    int m_epollfd;      // epoll文件描述符
    http_conn* users;   // HTTP 连接对象数组（每个客户端一个）

    //数据库相关
    connection_pool* m_connPool;  // 数据库连接池指针
    std::string m_user;           //登陆数据库用户名
    std::string m_passWord;      //登陆数据库密码
    std::string m_databaseName;   //使用的数据库名
    int m_sql_num;

    //线程池相关
    threadpool<http_conn>* m_pool;  // 线程池指针
    int m_thread_num;

    //epoll_event相关
    epoll_event events[MAX_EVENT_NUMBER];  // epoll事件数组

    int m_listenfd;          // 监听 socket
    int m_OPT_LINGER;        // 是否优雅关闭
    // 触发模式（ET/LT），LT：只要socket缓冲区中有数据/可写，就会持续通知；ET：只在状态变化时通知一次（如：空→有数据）
    int m_TRIGMode;
    // 监听socket 触发模式，专门用于接受新连接（accept()），事件频率相对较低（新连接到达不频繁），处理方式简单、快速，只需要调用 accept()
    int m_LISTENTrigmode;
    // 连接socket 触发模式，处理HTTP请求/响应（read()/write()），事件频率可能非常高（多个请求、大数据传输），处理方式复杂，需要解析HTTP、处理业务逻辑、访问数据库等
    int m_CONNTrigmode;

    //定时器相关
    client_data* users_timer;    // 客户端定时器数据
    Utils utils;                 // 工具类，用于定时器管理

public:
    WebServer();
    ~WebServer();
    // 初始化函数
    void init(int port, std::string user, std::string passWord, std::string databaseName, 
        int log_write, int opt_linger, int trigmode, int sql_num, int thread_num, 
        int close_log, int actor_model);
    /* 用于初始化服务器参数：
    port：监听端口
    user/passWord/databaseName：数据库连接信息
    log_write：日志写入方式
    opt_linger：是否启用 SO_LINGER（优雅关闭）
    trigmode：触发模式（ET/LT）
    sql_num：数据库连接池大小
    thread_num：线程池线程数
    close_log：是否关闭日志
    actor_model：反应堆模型（Proactor/Reactor）*/

    // 主要功能模块初始化函数
    void thread_pool();    // 初始化线程池
    void sql_pool();       // 初始化数据库连接池
    void log_write();      // 初始化日志系统
    void trig_mode();      // 设置触发模式
    void eventListen();    // 创建监听 socket，绑定端口，设置 epoll，设置定时
    void eventLoop();      // 主事件循环

    // 定时器相关函数
    void timer(int connfd, struct sockaddr_in client_address);  //为新连接创建定时器
    void adjust_timer(util_timer* timer);  //调整定时器时间（用于活跃连接）
    void deal_timer(util_timer* timer, int sockfd);  //处理超时连接（关闭）

    // 事件处理函数
    bool dealclientdata();    // 处理客户端连接
    bool dealwithsignal(bool& timeout, bool& stop_server);  // 处理信号事件
    void dealwithread(int sockfd);    // 处理读事件
    void dealwithwrite(int sockfd);    // 处理写事件
};

#endif