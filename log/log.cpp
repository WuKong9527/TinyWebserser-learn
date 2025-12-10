#include <string.h>
#include <time.h>
#include <sys/time.h>
#include <stdarg.h>
#include <pthread.h>
#include <unistd.h> // for sleep
#include <vector>
#include "log.h"

using namespace std;

Log::Log()
{
    m_count = 0;
    m_is_async = false;
    m_fp = NULL;
    m_buf = NULL;
    m_log_queue = NULL;
}

Log::~Log()
{
    if (m_fp != NULL)
    {
        fflush(m_fp);
        fclose(m_fp);
        m_fp = NULL;
    }
    delete[] m_buf;
    m_buf = NULL;
    delete m_log_queue;
    m_log_queue = NULL;
}

// 异步需要设置阻塞队列的长度，同步不需要设置
bool Log::init(const char *file_name, int close_log, int log_buf_size, int split_lines, int max_queue_size)
{
    // 如果设置了max_queue_size,则设置为异步
    if (max_queue_size >= 1)
    {
        m_is_async = true;
        m_log_queue = new block_queue<std::string>(max_queue_size);
        pthread_t tid;
        // flush_log_thread为回调函数,这里表示创建线程异步写日志
        pthread_create(&tid, NULL, flush_log_thread, NULL);
    }

    m_close_log = close_log;
    m_log_buf_size = log_buf_size;
    m_buf = new char[m_log_buf_size];
    memset(m_buf, '\0', m_log_buf_size);
    m_split_lines = split_lines;

    time_t t = time(NULL);
    struct tm my_tm;
    localtime_r(&t, &my_tm);

    const char *p = strrchr(file_name, '/');
    char log_full_name[256] = {0};

    if (p == NULL)
    {
        snprintf(log_full_name, 255, "%d_%02d_%02d_%s",
                 my_tm.tm_year + 1900, my_tm.tm_mon + 1, my_tm.tm_mday, file_name);
    }
    else
    {
        strcpy(log_name, p + 1);
        strncpy(dir_name, file_name, p - file_name + 1);
        snprintf(log_full_name, 255, "%s%d_%02d_%02d_%s",
                 dir_name, my_tm.tm_year + 1900, my_tm.tm_mon + 1, my_tm.tm_mday, log_name);
    }

    m_today = my_tm.tm_mday;

    m_fp = fopen(log_full_name, "a");
    if (m_fp == NULL)
    {
        // 尝试回退到 stderr，避免 NULL 引起崩溃
        m_fp = stderr;
        return false;
    }

    return true;
}

void Log::write_log(int level, const char *format, ...)
{
    if (m_close_log)
    {
        return;
    }

    // 获取时间（线程安全）
    struct timeval now;
    gettimeofday(&now, NULL);
    time_t t = now.tv_sec;
    struct tm my_tm;
    localtime_r(&t, &my_tm);

    // 日志级别
    char s[16] = {0};
    switch (level)
    {
    case 0: strcpy(s, "[debug]:"); break;
    case 1: strcpy(s, "[info]:"); break;
    case 2: strcpy(s, "[warn]:"); break;
    case 3: strcpy(s, "[error]:"); break;
    default: strcpy(s, "[info]:"); break;
    }

    // 使用独立缓冲避免共享 m_buf 导致的竞态
    // 使用 vector 在堆上分配，避免大栈分配
    std::vector<char> tmp;
    tmp.resize(m_log_buf_size);

    // 写前缀时间+等级
    int prefix = snprintf(tmp.data(), 48,
                          "%d-%02d-%02d %02d:%02d:%02d.%06ld %s ",
                          my_tm.tm_year + 1900, my_tm.tm_mon + 1, my_tm.tm_mday,
                          my_tm.tm_hour, my_tm.tm_min, my_tm.tm_sec,
                          (long)now.tv_usec, s);
    if (prefix < 0) prefix = 0;
    if (prefix >= 48) prefix = 47;

    // 格式化可变参数部分
    va_list valst;
    va_start(valst, format);
    int available = (int)tmp.size() - prefix - 2; // 留2字节给 '\n' 和 '\0'
    if (available < 0) available = 0;
    int used = vsnprintf(tmp.data() + prefix, available + 1, format, valst); // available+1 保留末尾
    va_end(valst);

    if (used < 0) used = 0;
    if (used > available) used = available;

    int total = prefix + used;
    if (total > (int)tmp.size() - 2) total = (int)tmp.size() - 2;

    tmp[total] = '\n';
    tmp[total + 1] = '\0';

    std::string log_str(tmp.data(), (size_t)total + 1);

    // 异步模式并且队列未满：推入队列（不进行文件操作）
    if (m_is_async && m_log_queue != NULL && !m_log_queue->full())
    {
        m_log_queue->push(log_str);
        return;
    }

    // 若异步模式但队列满，或同步模式 => 在临界区内执行写入与切割
    m_mutex.lock();

    // 如果 m_fp 为 NULL（不应该，但防御），把它指向 stderr 且继续写入
    if (m_fp == NULL)
    {
        m_fp = stderr;
    }

    // 生产者路径也要负责维护 m_count（与消费者共享），保证在同一把锁内修改
    m_count++;

    // 检查是否需要切割（按天或按行）
    if (m_today != my_tm.tm_mday || m_count >= m_split_lines)
    {
        // flush + close 旧文件（若是 stderr 不关闭）
        if (m_fp != stderr && m_fp != NULL)
        {
            fflush(m_fp);
            fclose(m_fp);
            m_fp = NULL;
        }

        // 生成新文件名后缀
        char new_log[256] = {0};
        char tail[32] = {0};
        snprintf(tail, sizeof(tail), "%d_%02d_%02d_",
                 my_tm.tm_year + 1900, my_tm.tm_mon + 1, my_tm.tm_mday);

        if (m_today != my_tm.tm_mday)
        {
            // 新的一天，重置计数
            snprintf(new_log, sizeof(new_log) - 1, "%s%s%s", dir_name, tail, log_name);
            m_today = my_tm.tm_mday;
            m_count = 0;
        }
        else
        {
            long long idx = (m_count - 1) / m_split_lines; // 当前分片编号
            snprintf(new_log, sizeof(new_log) - 1, "%s%s%s.%lld", dir_name, tail, log_name, idx);
        }

        // 打开新文件，如果失败，兜底到 stderr（避免 NULL 导致崩溃）
        m_fp = fopen(new_log, "a");
        if (m_fp == NULL)
        {
            // 尝试多次打开（短暂重试）
            int retry = 0;
            while (retry < 2 && m_fp == NULL)
            {
                retry++;
                sleep(1);
                m_fp = fopen(new_log, "a");
            }
            if (m_fp == NULL)
            {
                m_fp = stderr;
            }
        }
    }

    // 写入（注意 m_fp 至少是 stderr）
    if (m_fp != NULL)
    {
        fputs(log_str.c_str(), m_fp);
    }

    m_mutex.unlock();
}

void Log::flush(void)
{
    m_mutex.lock();
    if (m_fp != NULL)
    {
        fflush(m_fp);
    }
    m_mutex.unlock();
}

// =============================
//   异步日志后台线程（消费者）
// =============================
void *Log::async_write_log()
{
    std::string single_log;

    while (m_log_queue != NULL && m_log_queue->pop(single_log))
    {
        m_mutex.lock();

        // 消费者负责增加计数（与生产者同一把锁保护）
        m_count++;

        // 获取当前时间判断是否按天切割（使用 time(NULL) 取最新时间）
        time_t t = time(NULL);
        struct tm my_tm;
        localtime_r(&t, &my_tm);

        // 文件切割逻辑
        if (m_today != my_tm.tm_mday || m_count >= m_split_lines)
        {
            if (m_fp != stderr && m_fp != NULL)
            {
                fflush(m_fp);
                fclose(m_fp);
                m_fp = NULL;
            }

            char new_log[256] = {0};
            char tail[32] = {0};
            snprintf(tail, sizeof(tail), "%d_%02d_%02d_",
                     my_tm.tm_year + 1900, my_tm.tm_mon + 1, my_tm.tm_mday);

            if (m_today != my_tm.tm_mday)
            {
                snprintf(new_log, sizeof(new_log) - 1, "%s%s%s", dir_name, tail, log_name);
                m_today = my_tm.tm_mday;
                m_count = 0;
            }
            else
            {
                long long idx = (m_count - 1) / m_split_lines;
                snprintf(new_log, sizeof(new_log) - 1, "%s%s%s.%lld", dir_name, tail, log_name, idx);
            }

            m_fp = fopen(new_log, "a");
            if (m_fp == NULL)
            {
                // 尝试短重试，若仍失败则使用 stderr 兜底
                int retry = 0;
                while (retry < 2 && m_fp == NULL)
                {
                    retry++;
                    sleep(1);
                    m_fp = fopen(new_log, "a");
                }
                if (m_fp == NULL)
                {
                    m_fp = stderr;
                    // 注意：此时仍会继续写到 stderr，避免 crash
                }
            }
        }

        // 写入到文件/兜底 stderr
        if (m_fp != NULL)
        {
            fputs(single_log.c_str(), m_fp);
        }

        m_mutex.unlock();
    }

    return NULL;
}
