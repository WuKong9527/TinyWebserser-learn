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
threadpool<T>::threadpool(int actor_model, connection_pool *connPool, int thread_number, int max_request)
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
/* Reactor模式流程：
时间线：
t1: 主线程: epoll检测到客户端A的socket可读
t2: 主线程: 将A的请求对象放入队列，设置m_state=0
t3: 主线程: m_queuestat.post() 通知线程
t4: 线程X: 从队列取出A请求
t5: 线程X: 调用request->read_once() 读取HTTP请求
t6: 线程X: 获取数据库连接，执行SQL查询
t7: 线程X: 生成HTML响应，设置m_state=1
t8: 线程X: 将请求对象重新放回队列（状态已变）
t9: 主线程: epoll检测到socket可写
t10:主线程: 再次将请求放入队列（m_state=1）
t11:线程Y: 取出请求，调用request->write()发送响应*/
/* Proactor模式流程：
时间线：
t1: 主线程: epoll检测到客户端A的socket可读
t2: 主线程: 调用read()读取完整HTTP请求数据
t3: 主线程: 将请求对象（含数据）放入队列
t4: 主线程: m_queuestat.post() 通知线程
t5: 线程X: 取出请求，数据已准备好
t6: 线程X: 获取数据库连接，执行SQL查询
t7: 线程X: 生成HTML响应，放回响应缓冲区
t8: 主线程: 检测到响应就绪，调用write()发送*/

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
            if(request->m_state == 0)  // m_state == 0表示读事件：线程负责执行读取后的业务处理
            {
                if(request->read_once())  // if读取成功
                {
                    connectionRAII mysqlcon(&request->mysql, m_connPool);  // 在处理前获取数据库连接（RAII）
                    request->process();   // 处理请求（解析+构建响应）

                    // 标记完成并通知主线程（切换到可写事件，使主线程触发 EPOLLOUT）
                    request->set_improv();
                    request->notify_write();
                }
                else              // 读取失败：标记需要定时器清理并通知主线程处理关闭
                {
                    request->set_improv();
                    request->set_timer_flag();
                    // 通知主线程用 EPOLLIN/EPOLLOUT 任一触发它来清理（这里用 EPOLLIN）
                    request->notify_read();
                }
            }
            else                  // m_state == 1表示写事件：线程负责把数据写回客户端
            {
                if(request->write())    // if写成功
                {
                    request->set_improv();
                    // 写完之后通常返回监听读事件，或保持连接
                    request->notify_read();  // 通知主线程继续监控读事件
                }
                else              // 写失败：标记需要定时器清理并通知主线程
                {
                    request->set_improv();
                    request->set_timer_flag();
                    request->notify_read();  // 通知主线程清理连接
                }
            }
        }   // Reactor模式下线程处理完一个阶段要重新放回队列，一阶段读取+处理请求和二阶段发送响应可能由不同线程处理
        else              // Proactor模式：异步IO，主线程已经完成IO读写，线程只处理业务
        {
            connectionRAII mysqlcon(&request->mysql, m_connPool);  // 获取数据库连接
            request->process();  // 直接处理（假设数据已准备好）
            // Proactor：若需要，线程可直接设置完成标志，但主线程并不 busy-wait
            request->set_improv();
            // 让主线程再次看到该fd(通常已在epoll中)，若需要特定通知可调notify_write/read
        }
    }
}

#endif