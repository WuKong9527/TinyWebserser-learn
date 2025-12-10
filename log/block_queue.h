/*************************************************************
*循环数组实现的阻塞队列，m_back = (m_back + 1) % m_max_size;  
*线程安全，每个操作前都要先加互斥锁，操作完后，再解锁
**************************************************************/

#ifndef BLOCK_QUEUE_H
#define BLOCK_QUEUE_H

#include <iostream>
#include <stdlib.h>
#include <pthread.h>
#include <sys/time.h>

#include "../lock/locker.h"

template <typename T>
class block_queue
{
private:
    locker m_mutex;
    cond m_cond;

    T* m_array;
    int m_size;
    int m_max_size;
    int m_front;
    int m_back;

public:
    block_queue(int max_size = 1000)
    {
        if (max_size <= 0)
        {
            exit(-1);
        }
        m_max_size = max_size;
        m_array = new T[max_size];
        m_size = 0;
        m_front = 0;
        m_back = 0;
    }

    void clear()
    {
        m_mutex.lock();
        m_size = 0;
        m_front = 0;
        m_back = 0;
        m_mutex.unlock();
    }

    ~block_queue()
    {
        m_cond.broadcast();
        m_mutex.lock();
        if (m_array != NULL)
            delete[] m_array;
        m_mutex.unlock();
    }

    bool full()
    {
        m_mutex.lock();
        bool flag = (m_size >= m_max_size);
        m_mutex.unlock();
        return flag;
    }

    bool empty()
    {
        m_mutex.lock();
        bool flag = (m_size == 0);
        m_mutex.unlock();
        return flag;
    }

    bool front(T& value)
    {
        m_mutex.lock();
        if (m_size == 0)
        {
            m_mutex.unlock();
            return false;
        }
        value = m_array[m_front];
        m_mutex.unlock();
        return true;
    }

    bool back(T& value)
    {
        m_mutex.lock();
        if (m_size == 0)
        {
            m_mutex.unlock();
            return false;
        }
        int last = (m_back + m_max_size - 1) % m_max_size;
        value = m_array[last];
        m_mutex.unlock();
        return true;
    }
    
    int size()
    {
        m_mutex.lock();
        int tmp = m_size;
        m_mutex.unlock();
        return tmp;
    }

    int max_size()
    {
        m_mutex.lock();
        int tmp = m_max_size;
        m_mutex.unlock();
        return tmp;
    }

    bool push(const T& item)
    {
        m_mutex.lock();
        if (m_size >= m_max_size)
        {
            m_mutex.unlock();
            return false;
        }
        m_array[m_back] = item;
        m_back = (m_back + 1) % m_max_size;
        m_size++;
        // 唤醒消费者
        m_cond.broadcast();
        m_mutex.unlock();
        return true;
    }

    bool pop(T& item)
    {
        m_mutex.lock();
        // 防止虚假唤醒，使用 while
        while (m_size <= 0)
        {
            if (!m_cond.wait(m_mutex.get()))
            {
                m_mutex.unlock();
                return false;
            }
        }
        item = m_array[m_front];
        m_front = (m_front + 1) % m_max_size;
        m_size--;
        m_mutex.unlock();
        return true;
    }

    bool pop(T& item, int ms_timeout)
    {
        struct timespec t;
        struct timeval now;
        gettimeofday(&now, NULL);
        t.tv_sec = now.tv_sec + ms_timeout / 1000;
        long nsec = (now.tv_usec * 1000) + (ms_timeout % 1000) * 1000000;

        t.tv_sec += nsec / 1000000000;
        t.tv_nsec = nsec % 1000000000;

        m_mutex.lock();
        // 防止虚假唤醒，使用 while
        while (m_size <= 0)
        {
            if (!m_cond.timewait(m_mutex.get(), t))
            {
                m_mutex.unlock();
                return false;
            }
        }
        item = m_array[m_front];
        m_front = (m_front + 1) % m_max_size;
        m_size--;

        m_mutex.unlock();
        return true;
    }
};

#endif