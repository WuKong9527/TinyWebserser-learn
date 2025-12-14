#include "webserver.h"

WebServer::WebServer()
{
    //http_conn类对象
    users = new http_conn[MAX_FD];

    //root文件夹路径
    // char server_path[200];
    // getcwd(server_path, 200);
    // char root[6] = "/root";
    // m_root = (char*)malloc(strlen(server_path) + strlen(root) + 1);
    // strcpy(m_root, server_path);
    // strcat(m_root, root);
    char server_path[500];
    if (!getcwd(server_path, sizeof(server_path))) 
    {
        perror("getcwd failed");
        server_path[0] = '\0';
    }
    const char *root_append = "/root";
    m_root = (char*)malloc(strlen(server_path) + strlen(root_append) + 1);
    if (m_root) 
    {
        strcpy(m_root, server_path);
        strcat(m_root, root_append);
    }

    //定时器
    users_timer = new client_data[MAX_FD];
}

WebServer::~WebServer()
{
    // 先停止/销毁线程池（如果存在），确保工作线程退出
    if (m_pool) { delete m_pool; m_pool = nullptr; }

    // 清理 epoll 与监听 fd
    if (m_epollfd > 0) close(m_epollfd);
    if (m_listenfd > 0) close(m_listenfd);
    if (m_pipefd[1] > 0) close(m_pipefd[1]);
    if (m_pipefd[0] > 0) close(m_pipefd[0]);

    delete[] users;
    delete[] users_timer;

    if (m_root) { free(m_root); m_root = nullptr; }
}

void WebServer::init(int port, std::string user, std::string passWord, std::string databaseName, 
        int log_write, int opt_linger, int trigmode, int sql_num, int thread_num, 
        int close_log, int actor_model)
{
    m_port = port;
    m_user = user;
    m_passWord = passWord;
    m_databaseName = databaseName;
    m_sql_num = sql_num;
    m_thread_num = thread_num;
    m_log_write = log_write;
    m_OPT_LINGER = opt_linger;
    m_TRIGMode = trigmode;
    m_close_log = close_log;
    m_actormodel = actor_model;
}

void WebServer::trig_mode()
{
    switch (m_TRIGMode)
    {
    case 0:                      //LT + LT：最简单、最稳定的模式适合，调试或对性能要求不高的场景
        m_LISTENTrigmode = 0;    //监听 socket 用 LT，
        m_CONNTrigmode = 0;      //连接 socket 也用 LT
        break;
    
    case 1:                      //LT + ET
        m_LISTENTrigmode = 0;    //监听socket用LT，简单可靠，确保不会错过新连接，即使一次accept()没处理完所有新连接，下次epoll还会通知，避免在新连接密集时遗漏连接
        m_CONNTrigmode = 1;      //连接socket用ET，追求极致性能，减少读写事件的通知次数，要求每次读取必须读到 EAGAIN/EWOULDBLOCK
        break;
    
    case 2:                      //ET + LT
        m_LISTENTrigmode = 1;
        m_CONNTrigmode = 0;
        break;
    
    case 3:                      //ET + ET：统一使用高性能模式，需要确保accept()循环调用直到返回 EAGAIN
        m_LISTENTrigmode = 1;    //监听 socket 用 ET
        m_CONNTrigmode = 1;      //连接 socket 也用 ET
        break;
    
    default:
        break;
    }
}

void WebServer::log_write()
{
    if(0 == m_close_log)
    {
        //初始化日志，m_log_write == 1为同步日志，m_log_write == 0为异步日志
        if(1 == m_log_write)
            Log::get_instance()->init("./ServerLog", m_close_log, 2000, 800000, 800);
        else
            Log::get_instance()->init("./ServerLog", m_close_log, 2000, 800000, 0);
    }
}

void WebServer::sql_pool()
{
    //初始化数据库连接池
    m_connPool = connection_pool::GetInstance();
    m_connPool->init("localhost", m_user, m_passWord, m_databaseName, 3306, m_sql_num, m_close_log);

    //初始化数据库读取表
    users->initmysql_result(m_connPool);
}

void WebServer::thread_pool()
{
    //线程池
    m_pool = new threadpool<http_conn>(m_actormodel, m_connPool, m_thread_num);
}

/*这个 eventListen 函数展示了 Linux高性能服务器编程的核心技术：
    1.TCP socket创建与配置（基础）
    2.epoll事件驱动（高性能关键）
    3.信号统一处理（可靠性）
    4.定时器管理（资源清理）
    5.非阻塞I/O（避免阻塞）
    理解这个函数，就理解了Linux C++网络编程的50%。
    剩下的50%是在eventLoop中处理这些事件的实际逻辑。
*/
void WebServer::eventListen()
{
    //网络编程基础步骤

    m_listenfd = socket(PF_INET, SOCK_STREAM, 0);
    /*创建监听socket
    PF_INET：IPv4协议族
    SOCK_STREAM：流式socket（TCP）
    返回值：文件描述符（fd），Linux中一切皆文件
    */
    assert(m_listenfd >= 0);    //assert：确保创建成功，失败则终止程序

    //设置优雅关闭连接（SO_LINGER），SO_LINGER 的作用：控制 close() 函数的行为
    if(0 == m_OPT_LINGER)  //默认/选项0
    {
        struct linger tmp = {0, 1};  //l_onoff = 0，l_linger忽略，行为：立即返回，系统尝试发送剩余数据
        setsockopt(m_listenfd, SOL_SOCKET, SO_LINGER, &tmp, sizeof(tmp));

    }
    else if(1 == m_OPT_LINGER)  //选项1
    {
        struct linger tmp = {1, 1};  //l_onoff = 1，l_linger = 1，行为：阻塞最多1秒，尽量发送剩余数据
        setsockopt(m_listenfd, SOL_SOCKET, SO_LINGER, &tmp, sizeof(tmp));
    }

    //绑定地址和端口（在写网络程序的时候，先建立TCP socket）
    int ret = 0;    //然后在绑定本地地址或连接远程地址时需要初始化sockaddr in结构
    struct sockaddr_in address;  //其中指定address family时一般设置为AF_INET，即使用IP。
    bzero(&address, sizeof(address));  // 清空结构体
    address.sin_family = AF_INET;      // AF_INET等同于PF_INET，都是IPv4
    address.sin_addr.s_addr = htonl(INADDR_ANY);  // 监听所有网卡
    address.sin_port = htons(m_port);  // 端口号（主机序→网络序）
    /*关键函数：
    htons()、htonl()常用在socket编程中服务器的bind()之前,用于确定服务器协议地址簇变量
    htons()常用于设置端口，htonl常用于设置IP地址,这两个函数是为了解决大小端问题而生的
    功能：将一个uint16_t或者uint32_t类型数值转换为网络字节序的数值，即大端模式(big-endian)（在主机本身就使用大端字节序时，函数通常被定义为空宏)
    htonl()：host to network long（32位）
    htons()：host to network short（16位）
    网络字节序：大端序，统一网络传输格式
    INADDR_ANY：0.0.0.0，监听所有网络接口
    */

    //设置地址重用（SO_REUSEADDR），解决的问题：服务器重启时出现"Address already in use"
    int flag = 1;
    setsockopt(m_listenfd, SOL_SOCKET, SO_REUSEADDR, &flag, sizeof(flag));
    /*假设场景：
    1. 服务器监听端口8080
    2. 崩溃或主动关闭
    3. 立即重启 → 报错：地址已被占用
    4. 原因：TCP的TIME_WAIT状态（2MSL，约1-4分钟）
    SO_REUSEADDR允许重用处于TIME_WAIT状态的端口，并且能够快速重启服务器，无需等待
    */

    //绑定地址和端口
    ret = bind(m_listenfd, (struct sockaddr*)&address, sizeof(address));
    assert(ret >= 0);

    //开始监听
    ret = listen(m_listenfd, 5);
    /*第二个参数5：backlog，已完成连接队列的最大长度
    客户端连接过程：
    1. 客户端connect() → SYN_SENT
    2. 服务器收到SYN → SYN_RCVD（半连接队列）
    3. 完成三次握手 → ESTABLISHED（已完成连接队列）
    4. 服务器accept()从队列中取出
    backlog=5意味着：最多有5个已完成连接等待accept
    */
    assert(ret >= 0);

    //初始化定时器
    utils.init(TIMESLOT);

    //epoll创建内核事件表
    // epoll_event events[MAX_EVENT_NUMBER];
    m_epollfd = epoll_create(5);  //创建epoll实例
    assert(m_epollfd != -1);

    //将监听socket加入epoll
    utils.addfd(m_epollfd, m_listenfd, false, m_LISTENTrigmode);
    http_conn::m_epollfd = m_epollfd;

    //创建管道用于信号处理
    ret = socketpair(PF_UNIX, SOCK_STREAM, 0, m_pipefd);
    /*socketpair创建一对连接的socket           Q: 为什么用socketpair而不是pipe？
    m_pipefd[0] ←连接→ m_pipefd[1]             1.pipe()：只能单向通信
        (读端)          (写端)                 2.socketpair()：创建一对双向socket，更灵活
        ↑加入epoll      ↑信号处理函数写入       3.这里只需要单向，但socketpair是常见做法
    */
    /*传统信号处理问题：
    1. 信号可能在主循环中任何时候到达
    2. 信号处理函数中不能调用非异步安全函数
    3. 多个信号可能丢失或合并
    解决方案：统一事件源
    信号 → 写入管道 → epoll监控管道 → 统一处理
    */
    assert(ret >= 0);
    utils.setnonblocking(m_pipefd[1]);  //设置管道写端为非阻塞写入(信号处理函数中不能阻塞，send()必须立即返回)
    utils.addfd(m_epollfd, m_pipefd[0], false, 0);  //将管道读端socket加入epoll(写端不需要epoll监听，因为不会主动读取)

    //设置信号处理
    utils.addsig(SIGPIPE, SIG_IGN);  // 忽略管道破裂信号，SIGPIPE：当向已关闭的socket写数据时触发
    utils.addsig(SIGALRM, utils.sig_handler, false);  // 定时器信号
    utils.addsig(SIGTERM, utils.sig_handler, false);  // 终止信号

    //启动定时器，周期性触发，用于检查所有连接的存活状态
    alarm(TIMESLOT);    // 5秒后发送SIGALRM信号
    /*
    alarm(5) → 5秒后 → 内核发送SIGALRM → 信号处理函数 → 写入管道
         → epoll检测到管道可读 → 处理超时逻辑 → 再次alarm(5)
    */

    //工具类,信号和描述符基础操作
    Utils::u_pipefd = m_pipefd;    //供信号处理函数使用，访问管道和epoll
    Utils::u_epollfd = m_epollfd;
}

void WebServer::timer(int connfd, struct sockaddr_in client_address)
{
    if (connfd < 0 || connfd >= MAX_FD) 
    {
        LOG_ERROR("invalid connfd %d", connfd);
        close(connfd);
        return;
    }

    //初始化HTTP连接对象
    users[connfd].init(connfd, client_address, m_root, m_CONNTrigmode, m_close_log, m_user, m_passWord, m_databaseName);
    /* 文件描述符作为数组索引
    为什么可以这样？
    1.socket文件描述符是连续的小整数
    2.Linux默认从3开始（0,1,2是stdin,stdout,stderr）
    3.直接作为数组索引，O(1)查找，效率极高
    */

    //初始化client_data数据
    //创建定时器，设置回调函数和超时时间，绑定用户数据，将定时器添加到时间轮中

    // 1. 初始化客户端数据
    users_timer[connfd].address = client_address;
    users_timer[connfd].sockfd = connfd;

    // 若已有旧定时器，先删除（避免内存泄漏与悬空指针）
    if (users_timer[connfd].timer) 
    {
        utils.m_timer_lst->del_timer(users_timer[connfd].timer);
        users_timer[connfd].timer = nullptr;
    }

    // 2. 创建定时器
    util_timer* timer = new util_timer;  // 创建定时器对象
    timer->user_data = &users_timer[connfd];  // 绑定用户数据
    timer->cb_func = cb_func;  // 设置超时回调函数

    // 3. 设置超时时间：当前时间 + 3*TIMESLOT
    time_t cur = time(NULL);
    timer->expire = cur + 3 * TIMESLOT;  // 15秒后超时

    // 4. 将定时器加入链表
    users_timer[connfd].timer = timer;   // 双向绑定
    utils.m_timer_lst->add_timer(timer);  // 加入时间轮
}

//若有数据传输，则将定时器往后延迟3个单位
//并对新的定时器在链表上的位置进行调整
void WebServer::adjust_timer(util_timer* timer)  //当连接有数据传输时，在dealwithread()或dealwithwrite()成功后调用
{
    time_t cur = time(NULL);
    timer->expire = cur + 3 * TIMESLOT;      // 重置为15秒后
    utils.m_timer_lst->adjust_timer(timer);   // 调整链表位置

    LOG_INFO("%s", "adjust timer once");
}

//处理超时连接
void WebServer::deal_timer(util_timer* timer, int sockfd)
{
    if (!timer) return;

    // 保存回调与 user_data（避免在 del_timer 之后访问被删除的 timer）
    auto cb = timer->cb_func;
    client_data* ud = timer->user_data;

    // 先从链表中删除定时器（会 delete timer 并把 ud->timer 置 nullptr）
    utils.m_timer_lst->del_timer(timer);

    // 保守地把 users_timer[sockfd].timer 置空（del_timer 已做，但确保一致）
    if(sockfd >= 0 && sockfd < MAX_FD)
        users_timer[sockfd].timer = nullptr;

    // 再执行回调（回调现在只能使用 ud，不要访问 timer）
    if(cb)
        cb(ud);
    
    // 由回调负责关闭 socket / 清理用户数据（通常）
    // LOG_DEBUG("close connection, fd=%d", sockfd);
}


//接受客户端连接
bool WebServer::dealclientdata()
{
    struct sockaddr_in client_address;
    socklen_t client_addrlength = sizeof(client_address);
    if(0 == m_LISTENTrigmode)  // LT模式
    {                          // 只accept一次（LT会持续通知）
        int connfd = accept(m_listenfd, (struct sockaddr*)&client_address, &client_addrlength);
        if(connfd < 0)
        {
            LOG_ERROR("%s:errno is:%d", "accept error", errno);
            return false;
        }
        if(http_conn::m_user_count >= MAX_FD)  //连接数限制检查
        {
            utils.show_error(connfd, "Internal server busy");
            close(connfd);  // 重要：关闭不接受的文件描述符
            LOG_ERROR("%s", "Internal server busy");
            return false;
        }
        // LOG_DEBUG("new connection accepted, fd=%d", connfd);
        timer(connfd, client_address);  // 创建定时器
    }
    else           // ET模式
    {
        while (1)  // 循环accept直到EAGAIN
        {
            int connfd = accept(m_listenfd, (struct sockaddr*)&client_address, &client_addrlength);
            if(connfd < 0)
            {
                if (errno == EAGAIN || errno == EWOULDBLOCK)
                {
                    break;       // 所有新连接处理完了，正常退出循环
                }
                if (errno == EINTR)
                {
                    continue;    // 被信号打断，继续尝试
                }
                LOG_ERROR("%s:errno is:%d", "accept error", errno);
                break;           // 其他错误记录日志然后退出循环
            }
            if (connfd >= MAX_FD)
            {
                LOG_ERROR("connfd >= MAX_FD (%d), closing", connfd);
                close(connfd);
                continue;
            }
            if(http_conn::m_user_count >= MAX_FD)  //连接数限制检查
            {
                utils.show_error(connfd, "Internal server busy");
                close(connfd);  // 重要：关闭不接受的文件描述符
                LOG_ERROR("%s", "Internal server busy");
                break;
            }
            // LOG_DEBUG("new connection accepted, fd=%d", connfd);
            timer(connfd, client_address);
        }
        return false;
    }
    return true;
}
/*
┌─────────────────────────────────────────────┐
│          连接生命周期管理机制                 │
├─────────────────────────────────────────────┤
│ 1. dealclientdata() 接受新连接                │
│ 2. timer() 为连接创建定时器                   │
│ 3. adjust_timer() 活跃连接刷新定时器           │
│ 4. deal_timer() 处理超时连接                  │
│ 5. cb_func() 超时回调（清理连接）              │
└─────────────────────────────────────────────┘
*/

//信号处理函数——处理通过管道传递的信号
//信号处理流程:信号到达 → 信号处理函数 → 写入管道 → epoll监控到 → dealwithsignal()读取并处理
bool WebServer::dealwithsignal(bool& timeout, bool& stop_server)
{
    int ret = 0;
    int sig;
    char signals[1024];    //一次读取最多1024个信号（避免信号堆积）
    ret = recv(m_pipefd[0], signals, sizeof(signals), 0);
    if(ret <= 0)
    {
        if (ret == 0) 
        {
            // 对端关闭管道，应该考虑终止服务
            LOG_ERROR("pipe closed");
            return false;
        }
        if (errno == EINTR || errno == EAGAIN) return true; 
        LOG_ERROR("recv from pipe failed: %s", strerror(errno));
        return false;
    }
    else
    {
        for(int i = 0; i < ret; ++i)
        {
            switch (signals[i])
            {
            case SIGALRM:
                timeout = true;
                break;
            
            case SIGTERM:
                stop_server = true;
                break;

            default:
                break;
            }
        }
    }
    return true;
}

//读事件处理
void WebServer::dealwithread(int sockfd)
{
    util_timer* timer = users_timer[sockfd].timer;

    if(1 == m_actormodel)    //Reactor模式读处理：把任务交给线程池后立即返回
    {
        if(timer)
        {
            adjust_timer(timer);    // 刷新定时器（连接活跃）
        }

        // 将读任务放入线程池队列
        m_pool->append(users + sockfd, 0);    // 0表示读操作

        // 不再 busy-wait 等待工作线程完成。工作线程会在完成后通过
        // request->notify_write() 或 request->notify_read() 来触发 epoll，
        // 主线程在收到对应事件时再进行后续处理（包括定时器检查/关闭）。
        return;

        // while (true)    // 等待工作线程处理完成，忙等待(busy-wait)，浪费CPU
        // {
        //     if(1 == users[sockfd].improv)       // 工作线程完成处理
        //     {
        //         if(1 == users[sockfd].timer_flag)    
        //         {
        //             deal_timer(timer, sockfd);       // 处理失败
        //             users[sockfd].timer_flag = 0;
        //         }
        //         users[sockfd].improv = 0;
        //         break;
        //     }   
        // }
    }
    else    //Proactor模式读处理：主线程先完成读取，再把请求交给线程池
    {
        if(users[sockfd].read_once())    // 主线程直接读取数据
        {
            LOG_INFO("deal with the client(%s)", inet_ntoa(users[sockfd].get_address()->sin_addr));

            //将HTTP请求处理任务放入线程池
            m_pool->append_p(users + sockfd);

            if(timer)
            {
                adjust_timer(timer);      // 刷新定时器
            }
        }
        else
        {
            deal_timer(timer, sockfd);     // 读取失败，关闭连接
        }
    }
}

//写事件处理
void WebServer::dealwithwrite(int sockfd)
{
    util_timer* timer = users_timer[sockfd].timer;

    if(1 == m_actormodel)    //Reactor模式写处理
    {
        if(timer)
        {
            adjust_timer(timer);    // 刷新定时器
        }

        m_pool->append(users + sockfd, 1);    // 将写任务放入队列（1 表示写操作）

        // 不再 busy-wait 等待工作线程完成。工作线程在完成后会通过
        // notify_read() 把事件改回 EPOLLIN（或关闭连接），主线程会在 epoll 中后续看到事件并处理。
        return;

        // while (true)                // 等待工作线程完成写入，忙等待(busy-wait)，浪费CPU
        // {
        //     if(1 == users[sockfd].improv)
        //     {
        //         if(1 == users[sockfd].timer_flag)
        //         {
        //             deal_timer(timer, sockfd);
        //             users[sockfd].timer_flag = 0;
        //         }
        //         users[sockfd].improv = 0;
        //         break;
        //     }   
        // }
    }
    else    //Proactor模式写处理
    {
        if(users[sockfd].write())      // 主线程直接写入数据
        {
            LOG_INFO("sent data to the client(%s)", inet_ntoa(users[sockfd].get_address()->sin_addr));

            if(timer)
            {
                adjust_timer(timer);    // 刷新定时器
            }
        }
        else
        {
            deal_timer(timer, sockfd);   // 写入失败，关闭连接
        }
    }
}

/*两种模式的时序对比
Reactor模式：                                     Proactor模式：
时间线：                                           时间线：
t1: epoll检测到socket可读                          t1: epoll检测到socket可读
t2: 主线程：adjust_timer() + append(读任务)        t2: 主线程：read_once() + append_p(处理任务)
t3: 工作线程：read() + process() → 设置improv=1    t3: 主线程：立即返回，继续监控其他事件
t4: 主线程：检测到improv=1，继续处理                t4: 工作线程：process() 处理业务
t5: epoll检测到socket可写                          t5: epoll检测到socket可写（响应就绪）
t6: 主线程：adjust_timer() + append(写任务)        t6: 主线程：write() 发送响应
t7: 工作线程：write() → 设置improv=1                t7: 刷新定时器，完成请求
t8: 主线程：检测到improv=1，请求完成
*/

/*
事件驱动的服务器模型
┌─────────────────────────────────────┐
│         eventLoop() 主循环           │
├─────────────────────────────────────┤
│ 1. epoll_wait() 等待事件             │
│ 2. 遍历所有触发的事件                 │
│ 3. 根据事件类型分发处理               │
│ 4. 处理定时器超时                    │
└─────────────────────────────────────┘
*/
void WebServer::eventLoop()
{
    LOG_INFO("========== WebServer Init ==========");
    LOG_INFO("Port              : %d", m_port);
    LOG_INFO("Actor model       : %s", m_actormodel ? "Reactor" : "Proactor");
    LOG_INFO("Trigger mode      : %d", m_TRIGMode);
    LOG_INFO("Thread pool size  : %d", m_thread_num);
    LOG_INFO("SQL pool size     : %d", m_sql_num);
    LOG_INFO("Log mode          : %s", m_log_write ? "Async" : "Sync");
    LOG_INFO("Close log         : %s", m_close_log ? "Yes" : "No");
    LOG_INFO("====================================");

    bool timeout = false;
    bool stop_server = false;

    while (!stop_server)    // 循环直到收到停止信号
    {
        int number = epoll_wait(m_epollfd, events, MAX_EVENT_NUMBER, -1);  // 等待事件
        if(number < 0 && errno != EINTR)
        {
            LOG_ERROR("%s", "epoll failure");
            break;
        }

        for(int i = 0; i < number; ++i)    // 处理所有事件
        {
            int sockfd = events[i].data.fd;

            //处理新到的客户连接
            if(sockfd == m_listenfd)  //新连接处理（监听socket）
            {
                bool flag = dealclientdata();
                if(!flag)
                    continue;
            }
            else if(events[i].events & (EPOLLRDHUP | EPOLLHUP | EPOLLERR))  //异常事件处理
            {   //EPOLLRDHUP:对端关闭连接(TCP half-close),EPOLLHUP:连接挂起(对端完全关闭),EPOLLERR:错误发生
                //服务器端关闭连接，移除对应的定时器
                util_timer* timer = users_timer[sockfd].timer;
                deal_timer(timer, sockfd);
            }
            else if((sockfd == m_pipefd[0]) && events[i].events & EPOLLIN)  //信号事件处理(管道)
            {
                bool flag = dealwithsignal(timeout, stop_server);
                if(!flag)
                    LOG_ERROR("%s", "dealwithsignal failure");
            }
            else if(events[i].events & EPOLLIN)  //读事件处理
            {
                dealwithread(sockfd);
            }
            else if(events[i].events & EPOLLOUT)  //写事件处理
            {
                dealwithwrite(sockfd);
            }
        }
        if(timeout)    // 在所有事件处理完后检查并处理定时器，不在事件循环中间打断
        {
            utils.timer_handler();    // 检查并清理超时连接
            LOG_INFO("%s", "timer tick");
            timeout = false;
        }
    }
}