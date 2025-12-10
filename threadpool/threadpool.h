#ifndef THREADPOOL_H
#define THREADPOOL_H

#include <list>
#include <cstdio>
#include <exception>
#include <pthread.h>
#include <atomic>
#include "../lock/locker.h"
#include "../CGImysql/sql_connection_pool.h"

template <typename T>
class threadpool
{
private:
    int m_thread_number;          //线程池中的线程数
    int m_max_requests;           //请求队列中允许的最大请求数
    pthread_t* m_threads;         //描述线程池的数组，其大小为m_thread_number
    std::list<T*> m_workqueue;    //请求队列
    locker m_queuelocker;         //保护请求队列的互斥锁
    sem m_queuestat;              //是否有任务需要处理
    connection_pool* m_connPool;  //数据库
    int m_actor_model;            //模型切换
    std::atomic<bool> m_stop;     //线程池停止标志

private:
    /*工作线程运行的函数，它不断从工作队列中取出任务并执行之*/
    static void* worker(void* arg);
    void run();

public:
    /*thread_number是线程池中线程的数量，max_requests是请求队列中最多允许的、等待处理的请求的数量*/
    threadpool(int actor_model, connection_pool* connPool, int thread_number = 8, int max_request = 10000);
    ~threadpool();
    bool append(T* request, int state);
    bool append_p(T* request);
};

template <typename T>
threadpool<T>::threadpool(int actor_model, connection_pool *connPool, int thread_number = 8, int max_request = 10000)
    : m_actor_model(actor_model), m_thread_number(thread_number), m_max_requests(max_request), m_threads(NULL), m_connPool(connPool), m_stop(false)
{
    if(thread_number <= 0 || max_request <= 0)
        throw std::exception();
    m_threads = new pthread_t[m_thread_number];
    if(!m_threads)
        throw std::exception();
    // 创建线程，但不 detach，这样可以在析构中安全 join    
    for(int i = 0; i < thread_number; ++i)
    {
        int ret = pthread_create(m_threads + i, NULL, worker, this);
        if(ret != 0)
        {
            // 创建失败：设置停止标志，唤醒已创建的线程并 join，然后清理
            m_stop.store(true);
            for(int j = 0; j < i; ++j)
                m_queuestat.post();
            for(int j = 0; j < i; ++j)
                pthread_join(m_threads[j], NULL);
            delete[] m_threads;
            m_threads = NULL;
            throw std::exception();
        }
    }
}

template <typename T>
threadpool<T>::~threadpool()
{
    // 通知所有线程退出
    m_stop.store(true);
    for (int i = 0; i < m_thread_number; ++i)
        m_queuestat.post();
    // join 所有线程以保证安全退出
    for(int i = 0; i < m_thread_number; ++i)
    {
        if(m_threads && m_threads[i])
            pthread_join(m_threads[i], NULL);
    }
    delete[] m_threads;
}

template <typename T>
bool threadpool<T>::append(T *request, int state)
{
    m_queuelocker.lock();
    if(m_workqueue.size() >= m_max_requests)
    {
        m_queuelocker.unlock();
        return false;
    }
    request->m_state = state;
    m_workqueue.push_back(request);
    m_queuelocker.unlock();
    m_queuestat.post();
    return true;
}

template <typename T>
bool threadpool<T>::append_p(T *request)
{
    m_queuelocker.lock();
    if(m_workqueue.size() >= m_max_requests)
    {
        m_queuelocker.unlock();
        return false;
    }
    m_workqueue.push_back(request);
    m_queuelocker.unlock();
    m_queuestat.post();
    return true;
}

template <typename T>
void *threadpool<T>::worker(void *arg)
{
    threadpool* pool = (threadpool*)arg;
    pool->run();
    return NULL;
}

/**Reactor模式特点：                        Proactor模式特点：
 * 1.主线程负责IO事件监听（select/epoll）    1.主线程完成异步IO操作
 * 2.工作线程负责同步的读写操作              2.工作线程只处理业务逻辑（请求解析+响应构建）
 * 3.一个请求需要两次线程池调度（读+写）      3.一个请求只需要一次线程池调度
 */
// 这是一个线程池工作线程的核心运行函数，实现了Reactor模式和Proactor模式两种事件处理模型
template <typename T>
void threadpool<T>::run()
{
    // 线程主循环：不断从工作队列中取出任务并执行
    while (!m_stop.load())  // 原子操作检查停止标志
    {
        // 1. 等待任务到达（条件变量等待）
        m_queuestat.wait();
        // 2. 检查是否要求停止
        if (m_stop.load())
        {
            break;  // 如果被唤醒并且要求停止，直接退出
        }
        // 3. 从工作队列中取出任务
        m_queuelocker.lock();
        if(m_workqueue.empty())
        {
            m_queuelocker.unlock();
            continue;
        }
        T* request = m_workqueue.front();
        m_workqueue.pop_front();
        m_queuelocker.unlock();
        if(!request)
            continue;
        // 4. 根据模式处理请求（核心）
        if(m_actor_model == 1)    // Reactor模式：同步IO，线程处理读写
        {
            if(request->m_state == 0)  // m_state == 0表示需要读取数据
            {
                if(request->read_once())  // 尝试读取数据
                {
                    request->improv = 1;  // 标记处理成功
                    connectionRAII mysqlcon(&request->mysql, m_connPool);  // 获取数据库连接
                    request->process();   // 处理请求（解析+构建响应）
                }
                else              // 读取失败
                {
                    request->improv = 1;
                    request->timer_flag = 1;  // 标记计时器标志（可能超时）
                }
            }
            else                  // m_state == 1表示需要写入数据
            {
                if(request->write())    // 尝试发送响应
                {
                    request->improv = 1;
                }
                else              // 写入失败
                {
                    request->improv = 1;
                    request->timer_flag = 1;
                }
            }
        }
        else              // Proactor模式（默认）：异步IO，主线程完成读写，线程只处理业务
        {
            connectionRAII mysqlcon(&request->mysql, m_connPool);  // 获取数据库连接
            request->process();  // 直接处理（假设数据已准备好）
        }
    }
}

#endif