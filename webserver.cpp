#include "webserver.h"

WebServer::WebServer()
{
    //http_conn类对象
    users = new http_conn[MAX_FD];

    //root文件夹路径
    char server_path[200];
    getcwd(server_path, 200);
    char root[6] = "/root";
    m_root = (char*)malloc(strlen(server_path) + strlen(root) + 1);
    strcpy(m_root, server_path);
    strcat(m_root, root);

    //定时器
    users_timer = new client_data[MAX_FD];
}

WebServer::~WebServer()
{
    close(m_epollfd);
    close(m_listenfd);
    close(m_pipefd[1]);
    close(m_pipefd[0]);
    delete[] users;
    delete[] users_timer;
    delete m_pool;
}

void WebServer::init(int port, std::string user, std::string passWord, std::string databaseName, 
        int log_write, int opt_linger, int trigmode, int sql_num, int thread_num, 
        int close_log, int actor_model)
{
    m_port = port;
    m_user = user;
    m_passwWord = passWord;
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
    case 0:                      //LT + LT
        m_LISTENTrigmode = 0;
        m_CONNTrigmode = 0;
        break;
    
    case 1:                      //LT + ET
        m_LISTENTrigmode = 0;
        m_CONNTrigmode = 1;
        break;
    
    case 2:                      //ET + LT
        m_LISTENTrigmode = 1;
        m_CONNTrigmode = 0;
        break;
    
    case 3:                      //ET + ET
        m_LISTENTrigmode = 1;
        m_CONNTrigmode = 1;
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
    m_connPool->init("localhost", m_user, m_passwWord, m_databaseName, 3306, m_sql_num, m_close_log);

    //初始化数据库读取表
    users->initmysql_result(m_connPool);
}

void WebServer::thread_pool()
{
    //线程池
    m_pool = new threadpool<http_conn>(m_actormodel, m_connPool, m_thread_num);
}