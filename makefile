# 编译器
CXX = g++

DEBUG ?= 1
ifeq ($(DEBUG),1)
    CXXFLAGS = -g -O0 -Wall
else
    CXXFLAGS = -O2 -DNDEBUG -Wall
endif

myServer: main.cpp ./timer/lst_timer.cpp ./http/http_conn.cpp ./log/log.cpp ./CGImysql/sql_connection_pool.cpp webserver.cpp config.cpp
	$(CXX) -o myServer $^ $(CXXFLAGS) -lpthread -lmysqlclient

clean:
	rm -f myServer