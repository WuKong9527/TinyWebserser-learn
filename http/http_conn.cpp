#include "http_conn.h"

#include <mysql/mysql.h>
#include <fstream>

//定义http响应的一些状态信息
const char* ok_200_title = "OK";
const char* error_400_title = "Bad Request";
const char* error_400_form = "Your request has bad syntax or is inherently impossible to staisfy.\n";
const char* error_403_title = "Forbidden";
const char* error_403_form = "You do not have permission to get file form this server.\n";
const char* error_404_title = "Not Found";
const char* error_404_form = "The requested file was not found on this server.\n";
const char* error_500_title = "Internal Error";
const char* error_500_form = "There was an unusual problem serving the request file.\n";

locker m_lock;
std::map<std::string, std::string> users;

void http_conn::initmysql_result(connection_pool* connPool)
{
    //先从连接池中取一个连接
    MYSQL* mysql = NULL;
    connectionRAII mysqlcon(&mysql, connPool);

    //在user表中检索username，passwd数据，浏览器端输入
    if(mysql_query(mysql, "SELECT username,passwd FROM user"))
    {
        LOG_ERROR("SELECT error:%s\n", mysql_error(mysql));
    }

    //从表中检索完整的结果集
    MYSQL_RES* result = mysql_store_result(mysql);
    if (!result) return;

    //返回结果集中的列数
    int num_fields = mysql_num_fields(result);

    //返回所有字段结构的数组
    MYSQL_FIELD* fields = mysql_fetch_fields(result);

    //从结果集中获取下一行，将对应的用户名和密码，存入map中
    while (MYSQL_ROW row = mysql_fetch_row(result))
    {
        std::string tmp1(row[0]);
        std::string tmp2(row[1]);
        users[tmp1] = tmp2;
    }
    mysql_free_result(result);
}

//对文件描述符设置非阻塞
int setnonblocking(int fd)
{
    int old_option = fcntl(fd, F_GETFL);
    int new_option = old_option | O_NONBLOCK;
    fcntl(fd, F_SETFL, new_option);
    return old_option;
}

//将内核事件表注册读事件，ET模式，选择开启EPOLLONESHOT
void addfd(int epollfd, int fd, bool one_shot, int TRIGMode)
{
    epoll_event event;
    event.data.fd = fd;

    if(1 == TRIGMode)
        event.events = EPOLLIN | EPOLLET | EPOLLRDHUP;
    else
        event.events = EPOLLIN | EPOLLRDHUP;

    if(one_shot)
        event.events |= EPOLLONESHOT;
    
    epoll_ctl(epollfd, EPOLL_CTL_ADD, fd, &event);
    setnonblocking(fd);
}

//从内核事件表删除文件描述符
void removefd(int epollfd, int fd)
{
    epoll_ctl(epollfd, EPOLL_CTL_DEL, fd, 0);
    close(fd);
}

//将事件重置为EPOLLONESHOT
void modfd(int epollfd, int fd, int ev, int TRIGMode)
{
    epoll_event event;
    event.data.fd = fd;

    event.events = ev | EPOLLONESHOT | EPOLLRDHUP;

    if(1 == TRIGMode)
        event.events |= EPOLLET;
    
    epoll_ctl(epollfd, EPOLL_CTL_MOD, fd, &event);
}

int http_conn::m_user_count = 0;
int http_conn::m_epollfd = -1;

//关闭连接，关闭一个连接，客户总量减一
void http_conn::close_conn(bool real_close)
{
    if(real_close && (m_sockfd != -1))
    {
        printf("close %d\n", m_sockfd);
        removefd(m_epollfd, m_sockfd);
        m_sockfd = -1;
        --m_user_count;
    }
}

//初始化连接,外部调用初始化套接字地址
void http_conn::init(int sockfd, const sockaddr_in& addr, char* root, int TRIGMode, int close_log, std::string user, std::string passwd, std::string sqlname)
{
    m_sockfd = sockfd;
    m_address = addr;

    addfd(m_epollfd, sockfd, true, TRIGMode);
    ++m_user_count;

    //当浏览器出现连接重置时，可能是网站根目录出错或http响应格式出错或者访问的文件中内容完全为空
    doc_root = root;
    m_TRIGMode = TRIGMode;
    m_close_log = close_log;

    strcpy(sql_user, user.c_str());
    strcpy(sql_passwd, passwd.c_str());
    strcpy(sql_name, sqlname.c_str());

    init();
}

//初始化新接受的连接
//check_state默认为分析请求行状态
void http_conn::init()
{
    mysql = NULL;
    bytes_to_send = 0;
    bytes_have_send = 0;
    m_check_state = CHECK_STATE_REQUESTLINE;
    m_linger = false;
    m_method = GET;
    m_url = 0;
    m_version = 0;
    m_host = 0;
    m_start_line = 0;
    m_checked_idx = 0;
    m_read_idx = 0;
    m_write_idx = 0;
    cgi = 0;
    m_state = 0;
    timer_flag = 0;
    improv = 0;

    memset(m_read_buf, '\0', READ_BUFFER_SIZE);
    memset(m_write_buf, '\0', WRITE_BUFFER_SIZE);
    memset(m_real_file, '\0', FILENAME_LEN);
}

// ---------- http_conn 原子标志与通知接口实现 ----------
void http_conn::set_improv()
{
    improv.store(1, std::memory_order_release);
}

void http_conn::reset_improv()
{
    improv.store(0, std::memory_order_release);
}

int http_conn::get_improv() const
{
    return improv.load(std::memory_order_acquire);
}

void http_conn::set_timer_flag()
{
    timer_flag.store(1, std::memory_order_release);
}

void http_conn::reset_timer_flag()
{
    timer_flag.store(0, std::memory_order_release);
}

int http_conn::get_timer_flag() const
{
    return timer_flag.load(std::memory_order_acquire);
}

void http_conn::notify_write()
{
    // 将该 socket 的 epoll 事件改为 EPOLLOUT，工作线程在处理完应答后调用
    modfd(m_epollfd, m_sockfd, EPOLLOUT, m_TRIGMode);
}

void http_conn::notify_read()
{
    // 将该 socket 的 epoll 事件改为 EPOLLIN，工作线程在写完成或需要主线程重置时调用
    modfd(m_epollfd, m_sockfd, EPOLLIN, m_TRIGMode);
}
// ---------- end http_conn 接口实现 ----------

//从状态机，用于分析出一行内容
//返回值为行的读取状态，有LINE_OK,LINE_BAD,LINE_OPEN
http_conn::LINE_STATUS http_conn::parse_line()
{
    char temp;
    // 遍历已读入缓冲区的数据，从已检查位置开始
    for(; m_checked_idx < m_read_idx; ++m_checked_idx)
    {
        temp = m_read_buf[m_checked_idx];  // 取出当前字符
        // 情况1：遇到回车符 '\r'
        if(temp == '\r')
        {
            // 如果 '\r' 是缓冲区中的最后一个字符
            if((m_checked_idx + 1) == m_read_idx)
                return LINE_OPEN;  // 行不完整，需要继续读取数据
            else if(m_read_buf[m_checked_idx + 1] == '\n')  // 如果 '\r' 后面紧跟着 '\n'
            {
                // 将 "\r\n" 替换为两个 '\0'，形成C字符串结束符
                m_read_buf[m_checked_idx++] = '\0';  // '\r' -> '\0'
                m_read_buf[m_checked_idx++] = '\0';  // '\n' -> '\0'
                return LINE_OK;  // 成功解析到完整一行
            }
            return LINE_BAD;  // '\r'后面不是'\n'，协议错误
        }
        else if(temp == '\n')  // 情况2：遇到换行符 '\n'（处理特殊情况）
        {
            // 如果 '\n' 前面是 '\r'（即 "\r\n" 但'\r'在上一轮被处理了）
            if(m_checked_idx > 1 && m_read_buf[m_checked_idx - 1] == '\r')
            {
                m_read_buf[m_checked_idx - 1] = '\0';  // 前一个'\r' -> '\0'
                m_read_buf[m_checked_idx++] = '\0';    // 当前'\n' -> '\0'
                return LINE_OK;
            }
            return LINE_BAD;  // 单独的'\n'，没有前面的'\r'，协议错误
        }
        // 情况3：普通字符，继续循环
    }
    // 遍历完所有数据，都没找到行结束符
    return LINE_OPEN;  // 行不完整，需要继续读取数据
}

//循环读取客户数据，直到无数据可读或对方关闭连接
//非阻塞ET工作模式下，需要一次性将数据读完
bool http_conn::read_once()
{
    // 提前检查缓冲区
    if(m_read_idx >= READ_BUFFER_SIZE)
    {
        LOG_ERROR("Read buffer overflow, size=%d", READ_BUFFER_SIZE);
        return false;  // 缓冲区已满，无法读取更多
    }  
    
    int bytes_read = 0;
    if(0 == m_TRIGMode)  //LT读取数据
    {
        // LT模式：只读取一次，如果没有读完，epoll会再次触发
        bytes_read = recv(m_sockfd, m_read_buf + m_read_idx, READ_BUFFER_SIZE - m_read_idx, 0);
        if(bytes_read < 0)
        {
            // 非阻塞socket，EAGAIN是正常情况（没有数据可读）
            if(errno == EAGAIN || errno == EWOULDBLOCK)
                return true;  // 没有读到数据，但也不是错误
            LOG_ERROR("recv error: %s", strerror(errno));
            return false;  // 真正的错误
        }
        else if(bytes_read == 0)
        {
            LOG_INFO("Connection closed by peer");
            return false;  // 对端关闭连接
        }
        m_read_idx += bytes_read;
        LOG_DEBUG("LT read %d bytes, total %d", bytes_read, m_read_idx);
        return true;
    }
    else  //ET读数据
    {
        int total_read = 0;

        while (true)  // 循环读取直到读完所有数据
        {
             // 关键：检查缓冲区是否还有空间
            if(m_read_idx >= READ_BUFFER_SIZE) {
                LOG_ERROR("ET mode: buffer full, cannot read more");
                break;
            }

            bytes_read = recv(m_sockfd, m_read_buf + m_read_idx, READ_BUFFER_SIZE - m_read_idx, 0);
            
            if(bytes_read < 0)  // 情况1：读取出错
            {
                if(errno == EAGAIN || errno == EWOULDBLOCK)
                {
                    break;  // 数据已读完，正常退出循环
                }
                else if(errno == EINTR)
                {
                    continue;  // 被信号中断，重试
                }
                else
                {
                    LOG_ERROR("ET recv error: %s", strerror(errno));
                    return false;  // 其他错误
                }
            }
            else if(bytes_read == 0)  // 情况2：对端关闭连接
            {
                LOG_INFO("ET: Connection closed by peer");
                return false;  // 连接关闭
            }
            // 情况3：成功读取数据
            m_read_idx += bytes_read;
            total_read += bytes_read;

            LOG_DEBUG("ET read %d bytes, now total %d", bytes_read, m_read_idx);
        }
        LOG_DEBUG("ET mode total read %d bytes in this round", total_read);
        return true;
    }
}

//解析http请求行，获得请求方法，目标url及http版本号
http_conn::HTTP_CODE http_conn::parse_request_line(char* text)
{
    // text指向的是已经parse_line()处理过的行，如："GET /index.html HTTP/1.1"
    // 1. 找到第一个空格或制表符的位置
    m_url = strpbrk(text, " \t");
    // strpbrk：在text中查找第一个出现的" "或"\t"
    // 结果：m_url指向" /index.html HTTP/1.1"（注意前面的空格）

    if(!m_url) return BAD_REQUEST;  // 没有空格，格式错误

    // 2. 将空格替换为字符串结束符'\0'，这样method就独立出来了
    *m_url++ = '\0';
    // *m_url = '\0'：将空格改为字符串结束符
    // m_url++：指针后移，现在m_url指向"/index.html HTTP/1.1"

    // 3. 提取HTTP方法
    char* method = text;  // method指向"GET\0"
    if(strcasecmp(method, "GET") == 0)  // 不区分大小写比较
        m_method = GET;  // 记录为GET方法
    else if(strcasecmp(method, "POST") == 0)
    {
        m_method = POST;  // 记录为POST方法
        cgi = 1;          // 标记需要CGI处理（POST通常有请求体）
    }
    else
        return BAD_REQUEST;  // 只支持GET和POST
    
    // 4. 跳过URL前的空格/制表符
    m_url += strspn(m_url, " \t");
    // strspn：计算连续的空格/制表符数量
    // 现在m_url指向"/index.html HTTP/1.1"

    // 5. 找到URL和版本号之间的分隔符
    m_version = strpbrk(m_url, " \t");
    // 找到URL后的空格，m_version指向" HTTP/1.1"

    if(!m_version) return BAD_REQUEST;  // 没有找到版本号，格式错误

    // 6. 分隔URL和版本号
    *m_version++ = '\0';
    // *m_version = '\0'：将空格改为字符串结束符
    // m_version++：指针后移，现在m_version指向"HTTP/1.1"，m_url指向"/index.html\0"

    // 7. 跳过版本号前的空格
    m_version += strspn(m_version, " \t");
    // 现在m_version指向"HTTP/1.1"

    // 8. 检查HTTP版本（只支持HTTP/1.1）
    if(strcasecmp(m_version, "HTTP/1.1") != 0)
        return BAD_REQUEST;  // 不支持其他版本
    
    // 9. 处理URL中的协议部分（如http://或https://）
    if(strncasecmp(m_url, "http://", 7) == 0)  // 比较前7个字符
    {
        m_url += 7;  // 跳过"http://"
        // 找到第一个'/'，得到路径部分
        m_url = strchr(m_url, '/');
        // 例如：http://www.example.com/index.html → /index.html
    }

    if(strncasecmp(m_url, "https://", 8) == 0)  // 比较前8个字符
    {
        m_url += 8;  // 跳过"https://"
        m_url = strchr(m_url, '/');  // 找到路径开始位置
    }
    
    // 10. 验证URL格式
    if(!m_url || m_url[0] != '/')
        return BAD_REQUEST;  // URL必须以'/'开头
    
    // 11. 特殊处理：当URL为根路径"/"时
    if(strlen(m_url) == 1)  // 只有"/"
        m_url = (char*)"/judge.html";  // 默认显示judge.html页面
    
    // 12. 改变主状态机的状态，准备解析请求头
    m_check_state = CHECK_STATE_HEADER;

    return NO_REQUEST;  // 请求还不完整，需要继续解析
}

//解析http请求的一个头部信息
http_conn::HTTP_CODE http_conn::parse_headers(char* text)
{
    if(text[0] == '\0')
    {
        if(m_content_length != 0)
        {
            m_check_state = CHECK_STATE_CONTENT;
            return NO_REQUEST;
        }
        return GET_REQUEST;
    }
    else if(strncasecmp(text, "Connection:", 11) == 0)
    {
        text += 11;
        text += strspn(text, " \t");
        if(strcasecmp(text, "keep-alive") == 0)
        {
            m_linger = true;
        }
    }
    else if(strncasecmp(text, "Content-length:", 15) == 0)
    {
        text += 15;
        text += strspn(text, " \t");
        m_content_length = atol(text);
    }
    else if(strncasecmp(text, "Host:", 5) == 0)
    {
        text += 5;
        text += strspn(text, " \t");
        m_host = text;
    }
    else
    {
        LOG_INFO("oop!unknow header: %s", text);
    }
    return NO_REQUEST;
}

//判断http请求是否被完整读入
http_conn::HTTP_CODE http_conn::parse_content(char* text)  //text: 指向请求体开始位置的指针
{
    // 检查是否已经读取了完整的请求体
    // m_read_idx: 已经从socket读取到的位置
    // m_checked_idx: 已经解析到的位置（头部结束的位置）
    // m_content_length: 请求体的长度（从Content-Length头部获取）
    if(m_read_idx >= (m_content_length + m_checked_idx))
    {
        // 请求体已完整读取
        text[m_content_length] = '\0';  // 添加字符串结束符
        //POST请求中最后为输入的用户名和密码
        m_string = text;  // 保存请求体数据指针
        return GET_REQUEST;  // 请求已完整
    }
    return NO_REQUEST;  // 请求体还未完整读取
}

/* 关键设计思想                                        对比：简单的一次性解析
1. 分离关注点                                          // 简单但低效的方法
    从状态机(parse_line)：负责技术问题（找到行边界）     char buffer[4096];  
    主状态机(process_read)：负责业务逻辑（解析HTTP语义） read_all_data(buffer);  // 阻塞直到收到完整请求
2. 流式处理                                            parse_entire_request(buffer);  // 一次性解析  
    不要求一次性收到完整请求                             // 问题：
    每次收到数据就尝试解析，能解析多少就解析多少          // 1. 必须等待完整请求，延迟高
3. 状态驱动                                            // 2. 可能被恶意的大请求阻塞
    明确的状态转移：REQUESTLINE → HEADER → (CONTENT)    // 3. 无法处理连接复用
    每个状态专注于自己的任务                             当前设计的优势：1.高效：收到数据立即处理；
4. 优雅的错误处理                                       2.安全：可以限制缓冲区大小，防止内存耗尽
    发现错误立即返回，不继续无效解析                      3.灵活：支持HTTP持久连接（多个请求复用）
    BAD_REQUEST、INTERNAL_ERROR等明确的状态码           4.可扩展：状态机模式易于理解和维护                                                  
*/

// 这是HTTP请求解析的主状态机，是整个服务器的核心解析引擎
http_conn::HTTP_CODE http_conn::process_read()
{
    LINE_STATUS line_status = LINE_OK;  // 从状态机状态（行解析结果）
    HTTP_CODE ret = NO_REQUEST;         // 主状态机结果
    char* text = 0;                     // 当前行的指针

    // 关键循环条件：两种情况下进入循环，进入循环意味着：要么有一行新数据，要么在解析请求体
    // 场景1：解析请求行/头部时（逐行解析）（line_status初始为LINE_OK）
    // while ((false && LINE_OK) || (parse_line() == LINE_OK))简化为：while (parse_line() == LINE_OK)
    // 只要parse_line()能解析出一行，就进入循环处理
    // 场景2：解析请求体时（不需要按行解析）（假设已经切换到CHECK_STATE_CONTENT状态）
    // line_status之前已被设为LINE_OK
    // while ((true && LINE_OK) || (不会执行parse_line()))简化为：while (true)
    // 直接进入循环，调用parse_content()

    // 第一个条件表明：当前正在解析请求体，并且上一轮解析是成功的                 第二个条件表明：只有调用parse_line()成功解析出一行时才进入循环
    while ((m_check_state == CHECK_STATE_CONTENT && line_status == LINE_OK) || ((line_status = parse_line()) == LINE_OK))
    {
        text = get_line();  // 获取当前行内容
        m_start_line = m_checked_idx;  // 记录下一行的起始位置
        LOG_INFO("%s", text);  // 日志记录

        // 主状态机：根据当前状态处理
        switch (m_check_state)
        {
        case CHECK_STATE_REQUESTLINE:  // 状态1：解析请求行
            ret = parse_request_line(text);  // 处理请求行,如："GET /index.html HTTP/1.1"
            if(ret == BAD_REQUEST)           // 注意：parse_request_line()内部会将状态改为CHECK_STATE_HEADER 
                return BAD_REQUEST;  // 格式错误，直接返回
            break;  // 继续循环，处理下一行（请求头）
        
        case CHECK_STATE_HEADER:  // 状态2：解析请求头
            ret = parse_headers(text);  // 处理头部：Host、Content-Type等
            if(ret == BAD_REQUEST)
                return BAD_REQUEST;
            else if(ret == GET_REQUEST)  // GET请求在这里就完成了
                return do_request();     // GET请求没有请求体，所以直接处理
            break;  // POST请求会继续，parse_headers()会将状态改为CHECK_STATE_CONTENT
        
        case CHECK_STATE_CONTENT:  // 状态3：解析请求体
            ret = parse_content(text);  // 检查请求体是否完整
            if(ret == GET_REQUEST)      // 请求体已完整
                return do_request();    // 处理POST请求
            line_status = LINE_OPEN;    // 请求体不完整，关键！设置line_status使循环退出
            break;                      // 退出循环，等待更多数据

        default:
            return INTERNAL_ERROR;
        }
    }
    return NO_REQUEST;  // 请求不完整，需要继续读取
}

/*这个服务器使用了一种简单的URL编码方案，通过URL中的数字来标识不同的功能：
URL	    含义	       处理类型
/0	    注册页面	    静态页面
/1	    登录页面	    静态页面
/2	    登录验证	    动态CGI
/3	    注册提交	    动态CGI
/5	    图片页面	    静态页面
/6	    视频页面	    静态页面
/7	    粉丝页面	    静态页面
其他	直接文件路径	 静态文件*/

//这是一个HTTP服务器的核心业务逻辑处理函数(请求处理)，负责根据URL将请求路由到不同的处理逻辑，
//包括静态文件服务(直接返回HTML、图片等静态文件)和动态CGI处理(处理登录、注册等业务逻辑)，最后
//还有文件安全验证(检查文件是否存在、可读、非目录)和性能优化(使用mmap内存映射加速文件读取)
http_conn::HTTP_CODE http_conn::do_request()
{
    // 1. 构建文件路径基础
    strcpy(m_real_file, doc_root);  // doc_root是网站根目录，如"/var/www"
    int len = strlen(doc_root);
    // 2. 分析URL的最后一个'/'后面的部分
    const char* p = strrchr(m_url, '/');  // p指向最后一个'/'

    // 3. 处理动态请求（CGI）
    if(cgi == 1 && (*(p + 1) == '2' || *(p + 1) == '3'))  // 处理登录&注册逻辑
    {
        //根据标志判断是登录检测还是注册检测
        char flag = m_url[1];

        char* m_url_real = (char*)malloc(sizeof(char) * 200);  // 1. 分配200字节的堆内存
        strcpy(m_url_real, "/");  // 2. 复制一个"/"到m_url_real开头
        strcat(m_url_real, m_url + 2);  // 3. 拼接m_url的第3个字符开始的部分
        strncpy(m_real_file + len, m_url_real, FILENAME_LEN - len - 1);  // 4. 将拼接结果复制到m_real_file缓冲区
        free(m_url_real);  // 5. 释放临时内存
        /*假设：doc_root = "/var/www/html"
                m_url = "/3register" （用户访问的URL）
            初始状态：
            m_real_file: "/var/www/html"
            len = 14 (doc_root的长度)
            // 步骤1-3：构建m_url_real
            m_url_real = "/" + (m_url + 2)
                        = "/" + "register"  // m_url+2跳过了"/3"
                        = "/register"
            // 步骤4：拼接完整路径
            strncpy(m_real_file + 14, "/register", ...)
            结果：m_real_file = "/var/www/html/register"******/
        
        //将用户名和密码提取出来
        //user=123&password=123
        char name[100], password[100];
        int i;
        for(i = 5; m_string[i] != '&'; ++i)  // i=5跳过"user="
            name[i - 5] = m_string[i];
        name[i - 5] = '\0';

        int j = 0;
        for(i = i + 10; m_string[i] != '\0'; ++i, ++j)  // i+10跳过"&password="
            password[j] = m_string[i];
        password[j] = '\0';

        if(*(p + 1) == '3')
        {
            //如果是注册，先检测数据库中是否有重名的，没有重名的，进行增加数据
            char* sql_insert = (char*)malloc(sizeof(char) * 200);
            // 构建SQL插入语句
            strcpy(sql_insert, "INSERT INTO user(username, passwd) VALUES(");
            strcat(sql_insert, "'");
            strcat(sql_insert, name);
            strcat(sql_insert, "', '");
            strcat(sql_insert, password);
            strcat(sql_insert, "')");

            m_lock.lock();  // 加锁保护共享资源
            if(users.find(name) == users.end())
            {
                int res = mysql_query(mysql, sql_insert);  // 执行SQL
                users.insert(std::pair<std::string, std::string>(name, password));  // 更新内存缓存

                if(!res)  // SQL执行成功
                    stpcpy(m_url, "/log.html");  // 重定向到登录页面
                else
                    strcpy(m_url, "/registerError.html");  // 注册失败页面
            }
            else
            {
                strcpy(m_url, "/registerError.html");  // 用户名已存在
            }
            m_lock.unlock();
        }
        else if(*(p + 1) == '2')  //如果是登录，直接判断
        {
            //若浏览器端输入的用户名和密码在表中可以查找到，返回1，否则返回0
            if(users.find(name) != users.end() && users[name] == password)
                strcpy(m_url, "/welcome.html");   // 登录成功
            else
                strcpy(m_url, "/logError.html");  // 登录失败
        }
    }

    // 4. 处理其他特殊URL（静态页面路由）
    if (*(p + 1) == '0')  // 注册页面
    {
        char* m_url_real = (char*)malloc(sizeof(char) * 200);
        strcpy(m_url_real, "/register.html");
        strncpy(m_real_file + len, m_url_real, strlen(m_url_real));
        free(m_url_real);
    }
    else if(*(p + 1) == '1')  // 登录页面
    {
        char* m_url_real = (char*)malloc(sizeof(char) * 200);
        strcpy(m_url_real, "/log.html");
        strncpy(m_real_file + len, m_url_real, strlen(m_url_real));
        free(m_url_real);
    }
    else if(*(p + 1) == '5')  // 图片页面
    {
        char* m_url_real = (char*)malloc(sizeof(char) * 200);
        strcpy(m_url_real, "/picture.html");
        strncpy(m_real_file + len, m_url_real, strlen(m_url_real));
        free(m_url_real);
    }
    else if(*(p + 1) == '6')  // 视频页面
    {
        char* m_url_real = (char*)malloc(sizeof(char) * 200);
        strcpy(m_url_real, "/video.html");
        strncpy(m_real_file + len, m_url_real, strlen(m_url_real));
        free(m_url_real);
    }
    else if(*(p + 1) == '7')  // 粉丝页面
    {
        char* m_url_real = (char*)malloc(sizeof(char) * 200);
        strcpy(m_url_real, "/fans.html");
        strncpy(m_real_file + len, m_url_real, strlen(m_url_real));
        free(m_url_real);
    }  
    else  // 处理cgi == 1即登录&注册逻辑后的页面，包括registerError（注册失败）页面、logError（登录失败）页面、log（登录）页面、welcome（登录成功）页面
    {
        strncpy(m_real_file + len, m_url, FILENAME_LEN - len - 1);
    }

    // 5. 检查文件并映射到内存
    if(stat(m_real_file, &m_file_stat) < 0)  // 检查文件是否存在
        return NO_RESOURCE;  // 404 Not Found
    
    if(!(m_file_stat.st_mode & S_IROTH))  // 检查文件是否可读
        return FORBIDDEN_REQUEST;  // 403 Forbidden
    
    if(S_ISDIR(m_file_stat.st_mode))  // 检查是否是目录（不允许访问目录）
        return BAD_REQUEST;  // 400 Bad Request
    
    // 6. 使用mmap将文件映射到内存，提高读取性能
    int fd = open(m_real_file, O_RDONLY);
    // mmap的参数 0：由内核选择映射地址；m_file_stat.st_size：映射的文件大小
    // PROT_READ：只读权限；MAP_PRIVATE：私有映射，修改不会写回文件
    // fd：文件描述符；0：文件偏移量
    m_file_address = (char*)mmap(0, m_file_stat.st_size, PROT_READ, MAP_PRIVATE, fd, 0);  // 像访问数组一样访问文件内容
    close(fd);  // 可以立即关闭，映射仍然有效
    /*  场景：发送静态文件给客户端                              为什么在HTTP服务器中使用mmap？
    // 1. 打开文件                                             1.零拷贝优势：比read少一次内核到用户的拷贝
    int fd = open(m_real_file, O_RDONLY);                     2.大文件处理：无需一次性加载整个文件到内存
    // 2. 将整个文件映射到内存                                  3.随机访问：可以像数组一样随机访问文件任意部分
    m_file_address = (char *)mmap(0, m_file_stat.st_size,     4.代码简洁：无需管理缓冲区
                              PROT_READ, MAP_PRIVATE, fd, 0); 5.多个进程可以共享同一文件的映射
    // 3. 立即关闭文件描述符（不影响映射）
    close(fd);
    // 4. 准备HTTP响应
    add_response("HTTP/1.1 200 OK\r\n");
    add_response("Content-Type: text/html\r\n");
    add_response("Content-Length: %ld\r\n", m_file_stat.st_size);
    add_response("\r\n");
    // 5. 直接发送内存中的数据（无需读取文件）
    add_response(m_file_address, m_file_stat.st_size);
    // 6. 发送完成后解除映射
    munmap(m_file_address, m_file_stat.st_size);
    */
    return FILE_REQUEST;
}

void http_conn::unmap()  // 服务器响应发送完成后解除映射
{
    if(m_file_address)
    {
        munmap(m_file_address, m_file_stat.st_size);
        m_file_address = 0;
    }
}

// 这是HTTP服务器的响应发送函数，使用writev系统调用进行分散/聚集IO（Scatter/Gather IO）
bool http_conn::write()
{
    // bytes_to_send: 总共需要发送的字节数
    // bytes_have_send: 已经发送的字节数
    // 情况1：没有数据需要发送，重新监听读事件
    int temp = 0;

    if(bytes_to_send == 0)
    {
        modfd(m_epollfd, m_sockfd, EPOLLIN, m_TRIGMode);
        init();  // 重置连接状态
        return true;
    }

    // 情况2：有数据需要发送，循环发送直到完成
    while (1)
    {
        // writev允许一次性写入多个不连续的内存缓冲区。这在HTTP响应中特别有用，
        // 因为响应通常由两部分组成:  m_iv[0]: HTTP响应头 + m_iv[1]: 文件内容（通过mmap映射）
        /* 实际示例：
        HTTP响应 =     响应头   +    文件内容
                  [m_write_buf]  [m_file_address]
                      ↑                 ↑
                    m_iv[0]           m_iv[1]
        */
        temp = writev(m_sockfd, m_iv, m_iv_count);  // 使用writev同时发送多个缓冲区
        // 尝试一次性发送m_iv[0]和m_iv[1]的所有数据，返回值temp：实际发送的字节数
        // 假设初始状态：
        // m_iv[0]: {m_write_buf, m_write_idx}      // 响应头
        // m_iv[1]: {m_file_address, 文件大小}        // 文件内容
        // bytes_to_send = m_write_idx + 文件大小
        // bytes_have_send = 0
        if(temp < 0)
        {
            if(errno == EAGAIN)  // 非阻塞socket，发送缓冲区已满
            {
                modfd(m_epollfd, m_sockfd, EPOLLOUT, m_TRIGMode);  // 监听可写事件
                return true;  // 稍后再试
            }
            unmap();  // 解除文件映射
            return false;  // 真正的错误，关闭连接
        }

        bytes_have_send += temp;  // 增加已发送字节数
        bytes_to_send -= temp;    // 减少待发送字节数
        if(bytes_have_send >= m_iv[0].iov_len)  // 情况A：已经完全发送了第一个缓冲区（响应头）
        {
            m_iv[0].iov_len = 0;  // 第一个缓冲区长度为0
            // 调整第二个缓冲区：从文件内容的适当位置开始,bytes_have_send - m_write_idx为已经发送的文件内容字节数
            m_iv[1].iov_base = m_file_address + (bytes_have_send - m_write_idx);
            m_iv[1].iov_len = bytes_to_send;  // 剩余需要发送的总字节数
        }
        else  // 情况B：只发送了部分第一个缓冲区,第一个缓冲区（响应头）还没发完
        {
            m_iv[0].iov_base = m_write_buf + bytes_have_send;  // 从未发送位置开始
            m_iv[0].iov_len = m_iv[0].iov_len - bytes_have_send;  // 剩余长度
        }

        // 发送完成处理
        if(bytes_to_send <= 0)
        {
            unmap();  // 解除文件内存映射

            // 重新监听读事件（等待下一个请求）
            modfd(m_epollfd, m_sockfd, EPOLLIN, m_TRIGMode);
            
            if(m_linger)  // HTTP长连接
            {
                init();   // 重置连接状态，复用连接
                return true;
            }
            else          // 非HTTP长连接（短连接）
            {
                return false;  // 关闭连接
            }
        }
    }
}


// 这个函数用于构建HTTP响应头，将格式化的字符串添加到写缓冲区m_write_buf中
bool http_conn::add_response(const char* format, ...)
{
    if(m_write_idx >= WRITE_BUFFER_SIZE)
        return false;
    
    va_list arg_list;
    va_start(arg_list, format);  // 使arg_list指向format后的第一个参数
    int len = vsnprintf(m_write_buf + m_write_idx, WRITE_BUFFER_SIZE - 1 - m_write_idx, format, arg_list);
    if(len >= WRITE_BUFFER_SIZE - 1 - m_write_idx)
    {
        va_end(arg_list);  // 清理可变参数列表
        return false;      // 缓冲区空间不足，字符串被截断
    }
    m_write_idx += len;  // 移动写指针
    va_end(arg_list);    // 清理可变参数列表

    LOG_INFO("request:%s", m_write_buf);

    return true;
}

bool http_conn::add_status_line(int status, const char* title)
{
    return add_response("%s %d %s\r\n", "HTTP/1.1", status, title);
}

bool http_conn::add_content_length(int content_length)
{
    return add_response("Content-Length:%d\r\n", content_length);
}

bool http_conn::add_content_type()
{
    return add_response("Content-Type:%s\r\n", "text/html");
}

bool http_conn::add_linger()
{
    return add_response("Connection:%s\r\n", m_linger ? "Keep-alive" : "close");
}

bool http_conn::add_blank_line()
{
    return add_response("%s", "\r\n");
}

bool http_conn::add_headers(int content_length)
{
    return add_content_length(content_length) && add_linger() && add_blank_line();
}

bool http_conn::add_content(const char* content)
{
    return add_response("%s", content);
}

// 这个函数根据不同的HTTP处理结果，构建相应的HTTP响应
bool http_conn::process_write(HTTP_CODE ret)
{
    switch (ret)
    {
    case INTERNAL_ERROR:
        add_status_line(500, error_500_title);
        add_headers(strlen(error_500_form));
        if(!add_content(error_500_form))
            return false;
        break;
    
    case BAD_REQUEST:
        add_status_line(400, error_400_title);
        add_headers(strlen(error_400_form));
        if(!add_content(error_400_form))
            return false;
        break;

    case NO_RESOURCE:
        add_status_line(404, error_404_title);
        add_headers(strlen(error_404_form));
        if(!add_content(error_404_form))
            return false;
        break;

    case FORBIDDEN_REQUEST:
        add_status_line(403, error_403_title);
        add_headers(strlen(error_403_form));
        if(!add_content(error_403_form))
            return false;
        break;

    case FILE_REQUEST:  // 文件请求成功
        add_status_line(200, ok_200_title);  // "HTTP/1.1 200 OK"
        if(m_file_stat.st_size != 0)  // 文件非空
        {
            add_headers(m_file_stat.st_size);
            m_iv[0].iov_base = m_write_buf;         // 响应头缓冲区
            m_iv[0].iov_len = m_write_idx;          // 响应头长度
            m_iv[1].iov_base = m_file_address;      // 文件内容（mmap映射）
            m_iv[1].iov_len = m_file_stat.st_size;  // 文件大小
            m_iv_count = 2;                         // 两个缓冲区
            bytes_to_send = m_write_idx + m_file_stat.st_size;  // 总发送字节数
            return true;
        }
        else  // 空文件
        {
            const char* ok_string = "<html><body></body></html>";
            add_headers(strlen(ok_string));
            if(!add_content(ok_string))
                return false;
        }
        break;

    default:
        return false;  // 未知状态，返回失败
    }
    //  最终设置（适用于所有非FILE_REQUEST情况，i.e.错误响应或空文件响应使用单缓冲区)
    m_iv[0].iov_base = m_write_buf;  // 所有内容都在m_write_buf中
    m_iv[0].iov_len = m_write_idx;   // 总长度
    m_iv_count = 1;                  // 单个缓冲区
    bytes_to_send = m_write_idx;     // 发送字节数
    return true;
}


// HTTP服务器的主处理流程
void http_conn::process()
{
    HTTP_CODE read_ret = process_read();  // 1. 解析HTTP请求
    if(read_ret == NO_REQUEST)  // 2. 如果请求不完整，继续等待数据
    {
        modfd(m_epollfd, m_sockfd, EPOLLIN, m_TRIGMode);
        return;
    }
    // 3. 根据解析结果构建HTTP响应
    bool write_ret = process_write(read_ret);  
    if(!write_ret)   // 4. 如果构建失败，关闭连接
    {
        close_conn();
    }
    modfd(m_epollfd, m_sockfd, EPOLLOUT, m_TRIGMode);  // 5. 注册可写事件，准备发送响应
}