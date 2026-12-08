#include <iostream>
#include <string>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <cstring>
#include <sys/epoll.h>
#include <sys/timerfd.h>
#include <sys/signalfd.h>
#include <csignal>
#include "../include/storage/ShardedKVStore.hpp"
#include "../include/server/ThreadPool.hpp"
#include "../include/network/SocketUtils.hpp"
#include "../include/network/ClientContext.hpp"
#include "../include/server/ClientHandler.hpp"

constexpr int PORT = 8080;
constexpr int MAX_EVENTS = 1024;

int main()
{
    // Block SIGINT/SIGTERM BEFORE creating ThreadPool so all worker threads inherit this mask
    sigset_t mask;
    sigemptyset(&mask);
    sigaddset(&mask,SIGINT);
    sigaddset(&mask,SIGTERM);
    if(sigprocmask(SIG_BLOCK,&mask,nullptr) == -1)
    {
        perror("sigprocmask failed");
        return 1;
    }

    ShardedKVStore store(32);

    int server_fd = socket(AF_INET,SOCK_STREAM,0);
    if(server_fd <= 0)
    {
        perror("Socket creation failed");
        return 1;
    }

    int opt = 1;
    setsockopt(server_fd,SOL_SOCKET,SO_REUSEADDR | SO_REUSEPORT,&opt,sizeof(opt));
    set_nonblocking(server_fd);

    struct sockaddr_in address;
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons(PORT);

    if(bind(server_fd,(struct sockaddr*) &address,sizeof(address)) < 0)
    {
        perror("Bind failed");
        return 1;
    }

    if(listen(server_fd,SOMAXCONN) < 0)
    {
        perror("Listen failed");
        return 1;
    }

    int epoll_fd = epoll_create1(0);
    if(epoll_fd == -1)
    {
        perror("epoll_create1 failed");
        return 1;
    }

    struct epoll_event event;
    event.data.fd = server_fd;
    event.events = EPOLLIN;
    epoll_ctl(epoll_fd,EPOLL_CTL_ADD,server_fd,&event);

    struct epoll_event events[MAX_EVENTS];
    std::cout << "High-Performance KV Server listening on port " << PORT << "...\n";

    int timer_fd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK);
    if(timer_fd == -1) 
    {
        perror("timerfd_create failed");
        return 1;
    }

    struct itimerspec ts;
    ts.it_value.tv_sec = 5;
    ts.it_value.tv_nsec = 0;
    ts.it_interval.tv_sec = 5;
    ts.it_interval.tv_nsec = 0;
    timerfd_settime(timer_fd, 0, &ts, nullptr);
    // 0 in 2nd param, means relative to now, nullptr in 4th param asks to discard old timer spec

    struct epoll_event timer_event;
    timer_event.data.fd = timer_fd;
    timer_event.events = EPOLLIN;
    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, timer_fd, &timer_event);

    int signal_fd = signalfd(-1,&mask,SFD_NONBLOCK | SFD_CLOEXEC);
    if(signal_fd == -1)
    {
        perror("signalfd failed");
        return 1;
    }

    struct epoll_event signal_event;
    signal_event.data.fd = signal_fd;
    signal_event.events = EPOLLIN;
    epoll_ctl(epoll_fd,EPOLL_CTL_ADD,signal_fd,&signal_event);

    bool server_running = true;

    {
        // Scoped with RAII: leaving this block drains queued tasks and joins all worker threads
        ThreadPool pool(4);

        while(server_running)
        {
            int num_events = epoll_wait(epoll_fd,events,MAX_EVENTS,-1);

            if(num_events == -1 && errno == EINTR) continue;

            for(int i = 0;i < num_events;i++)
            {
                if(events[i].data.fd == server_fd)
                {
                    while(true)
                    {
                        struct sockaddr_in client_addr;
                        socklen_t client_len = sizeof(client_addr);
                        int client_socket = accept(server_fd,(struct sockaddr*)& client_addr,&client_len);
                        if(client_socket < 0)
                        {
                            if(errno == EAGAIN || errno == EWOULDBLOCK) break;
                            if(errno == EINTR) continue;
                            perror("accept failed");
                            break;
                        }
                        
                        set_nonblocking(client_socket);

                        {
                            std::lock_guard <std::mutex> lock(contexts_mutex);
                            client_contexts[client_socket] = std::make_shared<ClientContext>();
                        }

                        struct epoll_event client_event;
                        client_event.data.fd = client_socket;
                        client_event.events = EPOLLIN | EPOLLONESHOT;
                        epoll_ctl(epoll_fd,EPOLL_CTL_ADD,client_socket,&client_event);
                    }
                }
                else if(events[i].data.fd == timer_fd)
                {
                    uint64_t expirations;
                    ssize_t s = read(timer_fd, &expirations, sizeof(expirations));
                    if (s != sizeof(expirations)) continue;
                    // expirations stores the number of times, the timer expired since the last successful read
                    // If read is successful, it returns 8, which matches with sizeof(expirations)

                    pool.enqueue([&store](){
                        store.clean_expired_keys();
                    });
                }
                else if(events[i].data.fd == signal_fd)
                {
                    struct signalfd_siginfo fdsi;
                    ssize_t s = read(signal_fd,&fdsi,sizeof(fdsi));
                    if(s == sizeof(fdsi))
                    {
                        std::cout << "\nInterrupt signal (" << fdsi.ssi_signo << ") received. Initiating graceful shutdown...\n";
                        server_running = false;
                        break;
                    }
                }
                else
                {
                    int client_socket = events[i].data.fd;
                    uint32_t triggered_events = events[i].events;
                    pool.enqueue([client_socket,&store,epoll_fd,triggered_events]() {
                        handle_client(client_socket,store,epoll_fd,triggered_events);
                    });
                }
            }
        } 
    } // ~ThreadPool() runs here — all worker threads have finished and joined

    std::cout << "Server shutting down cleanly.\n";

    // Safe to close all remaining client sockets now that no worker threads are running
    {
        std::lock_guard<std::mutex> lock(contexts_mutex);
        for(const auto& entry:client_contexts)
        {
            close(entry.first);
        }
        client_contexts.clear();
    }

    close(server_fd);
    close(epoll_fd);
    close(timer_fd);
    close(signal_fd);
    return 0;
}