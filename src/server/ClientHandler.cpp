#include "../../include/server/ClientHandler.hpp"
#include <sys/socket.h>
#include <unistd.h>
#include <sstream>
#include <sys/epoll.h>
#include <cerrno>
#include <vector>
#include <charconv>
#include <cstdint>
#include <cctype>

std::unordered_map <int,std::shared_ptr<ClientContext>> client_contexts;
std::mutex contexts_mutex;

enum class ParseStatus{
    Complete,
    Incomplete,
    Error
};

static bool parse_int(const std::string& buf,size_t start,size_t end,int64_t& out)
{
    if(start >= end) return false;
    auto res = std::from_chars(buf.data() + start,buf.data() + end,out);
    return res.ec == std::errc() && res.ptr == buf.data() + end;
}

// Attempts to parse one command starting at `offset`.
// Only advances `offset` when a full command is parsed (ParseStatus::Complete).

static ParseStatus try_parse_command(const std::string& buf, size_t& offset, std::vector<std::string>& args)
{
    args.clear();
    if(offset >= buf.size()) return ParseStatus::Incomplete;

    // Case 1: Binary-safe RESP Array (*<count>\r\n$<len>\r\n<bytes>\r\n...)
    if(buf[offset] == '*')
    {
        size_t line_end = buf.find("\r\n",offset + 1);
        if(line_end == std::string::npos) return ParseStatus::Incomplete;

        int64_t arg_count = 0;
        if(!parse_int(buf, offset + 1, line_end, arg_count) || arg_count <= 0 || arg_count > 1024)
        {
            return ParseStatus::Error;
        }

        size_t cursor = line_end + 2;
        args.reserve(static_cast<size_t>(arg_count));

        for(int64_t i = 0;i < arg_count;i++)
        {
            if(cursor >= buf.size()) return ParseStatus::Incomplete;
            if(buf[cursor] != '$') return ParseStatus::Error;

            size_t len_end = buf.find("\r\n", cursor + 1);
            if(len_end == std::string::npos) return ParseStatus::Incomplete;

            int64_t bulk_len = 0;
            if(!parse_int(buf, cursor + 1, len_end, bulk_len) || bulk_len < 0 || bulk_len > 64 * 1024 * 1024)
            {
                return ParseStatus::Error;
            }

            cursor = len_end + 2;
            size_t needed = static_cast<size_t>(bulk_len) + 2; // payload + trailing "\r\n"
            if(buf.size() - cursor < needed) return ParseStatus::Incomplete;

            if(buf[cursor + bulk_len] != '\r' || buf[cursor + bulk_len + 1] != '\n')
            {
                return ParseStatus::Error;
            }

            args.emplace_back(buf, cursor, static_cast<size_t>(bulk_len));
            cursor += needed;
        }

        offset = cursor;
        return ParseStatus::Complete;
    }

    // Case 2: Inline text command (e.g., "GET key\r\n" from nc or simple clients)
    size_t pos = buf.find('\n', offset);
    if(pos == std::string::npos) return ParseStatus::Incomplete;

    size_t line_len = pos - offset;
    if(line_len > 0 && buf[offset + line_len - 1] == '\r')
    {
        --line_len;
    }

    std::istringstream iss(buf.substr(offset, line_len));
    std::string token;
    while(iss >> token)
    {
        args.push_back(std::move(token));
    }

    offset = pos + 1;
    return ParseStatus::Complete;
}

void handle_client(int client_socket,ShardedKVStore& store,int epoll_fd,uint32_t events)
{
    auto close_client = [&]() {
        {
            std::lock_guard<std::mutex> lock(contexts_mutex);
            client_contexts.erase(client_socket);
        }
        close(client_socket);
    };

    if(events & (EPOLLERR | EPOLLHUP))
    {
        close_client();
        return;
    }

    // Acquire the context pointer once; release contexts_mutex immediately
    std::shared_ptr<ClientContext> ctx;
    {
        std::lock_guard<std::mutex> lock(contexts_mutex);
        auto it = client_contexts.find(client_socket);
        if(it == client_contexts.end()) return;
        ctx = it -> second;
    }

    if(events & EPOLLOUT)
    {
        ssize_t bytes_sent = send(client_socket,ctx->write_buffer.c_str(),ctx->write_buffer.length(),MSG_NOSIGNAL);

        if(bytes_sent < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)
        {
            close_client();
            return;
        }

        if(bytes_sent > 0)
        {
            ctx->write_buffer.erase(0,bytes_sent);
        }

        struct epoll_event event;
        event.data.fd = client_socket;

        if(ctx->write_buffer.empty())
        {
            event.events = EPOLLIN | EPOLLONESHOT;
        }
        else
        {
            event.events = EPOLLOUT | EPOLLONESHOT;
        }
        
        epoll_ctl(epoll_fd,EPOLL_CTL_MOD,client_socket,&event);
        return;
    }

    bool peer_closed = false;
    char buffer[4096];
    while(true)
    {
        ssize_t bytes_read = read(client_socket,buffer,sizeof(buffer));
        if(bytes_read > 0)
        {
            ctx -> read_buffer.append(buffer,bytes_read);
        }
        else if(bytes_read == 0)
        {
            peer_closed = true;
            break;
        }
        else 
        {
            if(errno == EAGAIN || errno == EWOULDBLOCK) break;
            if(errno == EINTR) continue;
            close_client();
            return;
        }
    }

    size_t offset = 0;
    std::vector<std::string> args;
    while(offset < ctx -> read_buffer.size())
    {
        ParseStatus status = try_parse_command(ctx -> read_buffer, offset, args);
        if(status == ParseStatus::Incomplete) break;
        if(status == ParseStatus::Error)
        {
            ctx -> write_buffer += "-ERR protocol error\r\n";
            peer_closed = true;
            offset = ctx -> read_buffer.size();
            break;
        }

        if(args.empty()) continue;

        std::string command = args[0];
        for(char& c : command)
        {
            c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        }

        std::string response;

        if(command == "PING")
        {
            if(args.size() == 1)
            {
                response = "+PONG\r\n";
            }
            else
            {
                response = "$" + std::to_string(args[1].size()) + "\r\n" + args[1] + "\r\n";
            }
        }
        else if(command == "SET")
        {
            if(args.size() != 3)
            {
                response = "-ERR wrong number of arguments for 'SET' command\r\n";
            }
            else
            {
                store.set(args[1], args[2]);
                response = "+OK\r\n";
            }
        }
        else if(command == "SETEX")
        {
            int64_t ttl = 0;
            if(args.size() != 4)
            {
                response = "-ERR wrong number of arguments for 'SETEX' command\r\n";
            }
            else if(!parse_int(args[2], 0, args[2].size(), ttl) || ttl <= 0)
            {
                response = "-ERR invalid expire time in 'SETEX' command\r\n";
            }
            else
            {
                store.set(args[1], args[3], static_cast<int>(ttl));
                response = "+OK\r\n";
            }
        }
        else if(command == "GET")
        {
            if(args.size() != 2)
            {
                response = "-ERR wrong number of arguments for 'GET' command\r\n";
            }
            else
            {
                auto result = store.get(args[1]);
                if(result)
                {
                    response = "$" + std::to_string(result -> size()) + "\r\n" + *result + "\r\n";
                }
                else
                {
                    response = "$-1\r\n";
                }
            }
        }
        else if(command == "DEL")
        {
            if(args.size() < 2)
            {
                response = "-ERR wrong number of arguments for 'DEL' command\r\n";
            }
            else
            {
                int removed_count = 0;
                for(size_t i = 1;i < args.size();i++)
                {
                    if(store.remove(args[i])) ++removed_count;
                }
                response = ":" + std::to_string(removed_count) + "\r\n";
            }
        }
        else
        {
            response = "-ERR unknown command\r\n";
        }
        
        ctx -> write_buffer += response;
    }

    if(offset > 0)
    {
        ctx -> read_buffer.erase(0,offset);
    }

    {
        while(!ctx -> write_buffer.empty())
        {
            ssize_t bytes_sent = send(client_socket,ctx -> write_buffer.c_str(),ctx -> write_buffer.length(),MSG_NOSIGNAL);

            if(bytes_sent > 0)
            {
                ctx -> write_buffer.erase(0,bytes_sent);
            }
            else if(bytes_sent < 0)
            {
                if(errno == EINTR) continue;
                if(errno == EAGAIN || errno == EWOULDBLOCK) break;
                close_client();
                return;
            }
            else
            {
                break;
            }
        }

        if(peer_closed && ctx -> write_buffer.empty())
        {
            close_client();
            return;
        }

        struct epoll_event event;
        event.data.fd = client_socket;

        if(ctx->write_buffer.empty())
        {
            event.events = EPOLLIN | EPOLLONESHOT;
        }
        else
        {
            event.events = EPOLLOUT | EPOLLONESHOT;
        }
        
        epoll_ctl(epoll_fd,EPOLL_CTL_MOD,client_socket,&event);
    }
}