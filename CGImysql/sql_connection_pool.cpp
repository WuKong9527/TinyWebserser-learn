#include <mysql/mysql.h>
#include <stdio.h>
#include <string>
#include <string.h>
#include <stdlib.h>
#include <list>
#include <pthread.h>
#include <iostream>

#include "sql_connection_pool.h"

connection_pool::connection_pool()
{
    m_CurConn = 0;
    m_FreeConn = 0;
}

connection_pool* connection_pool::GetInstance(){
    static connection_pool instance;
    return &instance;
}

//构造初始化
void connection_pool::init(std::string url, std::string User, std::string Password,
                           std::string DatabaseName, int Port, int MaxConn, int close_log)
{
    m_url = url;
    m_Port = Port;
    m_User = User;
    m_Password = Password;
    m_DatabaseName = DatabaseName;
    m_close_log = close_log;

    MYSQL* con = nullptr;

    for(int i = 0; i < MaxConn; ++i)
    {
        con = mysql_init(NULL);
        if(!con)
        {
            LOG_ERROR("MySQL Init Error!");
            // FIX: 不直接 exit，保持剩余连接正常
            continue;
        }

        con = mysql_real_connect(con, url.c_str(), User.c_str(), Password.c_str(),
                                 DatabaseName.c_str(), Port, NULL, 0);

        if(!con)
        {
            // FIX: real_connect 失败时不能 mysql_close(NULL)
            LOG_ERROR("MySQL real_connect Error: %s", mysql_error(con));
            mysql_close(mysql_init(NULL)); // 安全关闭一个 dummy
            continue;
        }

        connList.push_back(con);
        ++m_FreeConn;
    }

    // FIX: 防止无连接时构造空信号量
    if(m_FreeConn == 0)
    {
        LOG_ERROR("No MySQL connections created!");
        m_MaxConn = 0;
        return;
    }

    reserve = sem(m_FreeConn);
    m_MaxConn = m_FreeConn;
}

//获取连接
MYSQL* connection_pool::GetConnection()
{
    if(m_FreeConn == 0)
        return NULL;

    reserve.wait(); // FIX: 顺序正确

    lock.lock();
    if(connList.empty())
    {
        lock.unlock();
        return NULL;
    }

    MYSQL* con = connList.front();
    connList.pop_front();

    // 检查连接是否有效
    if(mysql_ping(con) != 0)
    {
        LOG_INFO("MySQL connection lost, recreating...");
        mysql_close(con);

        MYSQL* newCon = mysql_init(NULL);
        if(newCon)
        {
            newCon = mysql_real_connect(newCon, m_url.c_str(), m_User.c_str(),
                                        m_Password.c_str(), m_DatabaseName.c_str(),
                                        m_Port, NULL, 0);
        }

        if(newCon)
        {
            con = newCon;
            LOG_INFO("Recreated MySQL connection");
        }
        else
        {
            LOG_ERROR("Failed to recreate MySQL connection");
            // FIX: 不减少信号量，保持一致性
            lock.unlock();
            reserve.post();
            return NULL;
        }
    }

    --m_FreeConn;
    ++m_CurConn;

    lock.unlock();
    return con;
}

//释放连接
bool connection_pool::ReleaseConnection(MYSQL* con)
{
    if(!con)
        return false;

    lock.lock();

    bool valid = true;

    // 检查连接状态
    if(mysql_ping(con) != 0)
    {
        LOG_INFO("MySQL connection invalid when releasing, closing...");

        mysql_close(con);
        valid = false;

        MYSQL* newCon = mysql_init(NULL);
        if(newCon)
        {
            newCon = mysql_real_connect(newCon, m_url.c_str(), m_User.c_str(),
                                        m_Password.c_str(), m_DatabaseName.c_str(),
                                        m_Port, NULL, 0);
        }

        if(newCon)
        {
            con = newCon;
            valid = true;
            LOG_INFO("Successfully replaced invalid connection");
        }
        else
        {
            LOG_ERROR("Failed to replace invalid connection");
        }
    }

    if(valid)
    {
        connList.push_back(con);
        ++m_FreeConn;
        --m_CurConn;

        lock.unlock();
        reserve.post();
        return true;
    }
    else
    {
        --m_CurConn; // FIX: 不 push 回去，但要保证计数一致
        lock.unlock();
        return false;
    }
}

//销毁连接池
void connection_pool::DestroyPool()
{
    lock.lock();

    for(auto& con : connList)
        mysql_close(con);

    connList.clear();
    m_CurConn = 0;
    m_FreeConn = 0;

    lock.unlock();
}

int connection_pool::GetFreeConn()
{
    lock.lock();
    int freeCount = m_FreeConn;
    lock.unlock();
    return freeCount;
}

connection_pool::~connection_pool()
{
    DestroyPool();
}

connectionRAII::connectionRAII(MYSQL** con, connection_pool* pool)
{
    *con = pool->GetConnection();
    conRAII = *con;
    poolRAII = pool;
}

connectionRAII::~connectionRAII()
{
    if(conRAII) // FIX: 为空时不能释放
        poolRAII->ReleaseConnection(conRAII);
}
