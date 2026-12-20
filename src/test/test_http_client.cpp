// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#undef NDEBUG
#include <assert.h>
#include <stdio.h>
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <time.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/epoll.h>
#include <netinet/in.h>
#include <map>
#include <functional>

#include "http_client.h"
#include "timerfd_manager.h"

static const std::string request = "GET / HTTP/1.1\r\nHost: test\r\nConnection: keep-alive\r\n\r\n";

enum { FAIL_REQUEST, FAIL_REQUEST_NEXT_IN_CB, FAIL_WEBSOCKET };

// A request or websocket that fails inside http_request() or open_websocket() must not
// leave its timeout timer armed, also when its callback sends the next request.
// TCP connect() to a multicast address fails at once with ENETUNREACH on Linux.
// The leftover timer used to fail the client's next request with a false timeout
// (or run on a freed client when the failed request's callback closed it)
static void test_sync_error_leaves_no_timer(int mode)
{
    printf("test_sync_error_leaves_no_timer %d\n", mode);
    // Timers fire only on tick(), sockets are never polled
    timerfd_manager_t tfd(nullptr);
    tfd.set_fd_handler = [](int, bool, std::function<void(int, int)>) {};
    std::string err;
    http_context_t *ctx = http_context_init(&tfd, "", "", "", false, err);
    assert(ctx && err == "");
    http_co_t *cli = http_init(ctx);

    // Stays connecting: only its own 5 s timeout can end it
    std::string err1, err2, err3;
    auto send_next = [&](std::string & err_out)
    {
        http_request(cli, "127.0.0.1:1", request, { .timeout = 5000, .keepalive = true }, [&](http_message_t *msg)
        {
            err_out = msg->error;
        });
    };
    auto on_fail = [&](http_message_t *msg)
    {
        err1 = msg->error;
        if (mode == FAIL_REQUEST_NEXT_IN_CB)
            send_next(err2);
    };
    if (mode == FAIL_WEBSOCKET)
        open_websocket(cli, "224.0.0.1:1", "test", "/", { .timeout = 1000 }, on_fail);
    else
        http_request(cli, "224.0.0.1:1", request, { .timeout = 1000, .keepalive = true }, on_fail);
    assert(err1 != "");
    if (mode != FAIL_REQUEST_NEXT_IN_CB)
        send_next(err2);
    tfd.tick((timespec){ .tv_sec = 2 });
    assert(err2 == "");
    // End the second request early: a second timer armed for it would fail the third one
    http_close(cli);
    send_next(err3);
    tfd.tick((timespec){ .tv_sec = 4 });
    assert(err3 == "");
    tfd.tick((timespec){ .tv_sec = 2 });
    assert(err3 == "HTTP request timed out");

    http_close(cli);
    http_destroy(cli);
    http_context_destroy(ctx);
    printf("test_sync_error_leaves_no_timer %d passed\n", mode);
}

// A keep-alive HTTP server must not leak headers from the previous request into
// the next one: a request without Content-Length/Content-Type/Connection must be
// dispatched immediately instead of waiting for a stale Content-Length body.
static void test_server_keepalive_resets_headers()
{
    printf("test_server_keepalive_resets_headers\n");
    int sv[2];
    assert(socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);
    for (int i = 0; i < 2; i++)
    {
        int flags = fcntl(sv[i], F_GETFL, 0);
        assert(flags >= 0 && fcntl(sv[i], F_SETFL, flags | O_NONBLOCK) == 0);
    }
    std::map<int, std::pair<bool, std::function<void(int, int)>>> handlers;
    timerfd_manager_t tfd([&](int fd, bool writable, std::function<void(int, int)> cb)
    {
        if (cb)
            handlers[fd] = { writable, std::move(cb) };
        else
            handlers.erase(fd);
    });
    auto pump = [&](int timeout_ms)
    {
        std::vector<pollfd> pfds;
        for (auto &kv: handlers)
            pfds.push_back((pollfd){ .fd = kv.first, .events = (short)(POLLIN | (kv.second.first ? POLLOUT : 0)), .revents = 0 });
        int res = poll(pfds.data(), pfds.size(), timeout_ms);
        if (res <= 0)
            return;
        for (auto &p: pfds)
        {
            if (!p.revents)
                continue;
            int events = 0;
            if (p.revents & POLLIN)
                events |= EPOLLIN;
            if (p.revents & POLLOUT)
                events |= EPOLLOUT;
            if (p.revents & (POLLHUP|POLLERR))
                events |= EPOLLRDHUP | EPOLLERR;
            auto it = handlers.find(p.fd);
            if (it != handlers.end())
            {
                auto cb = it->second.second;
                cb(p.fd, events);
            }
        }
    };
    std::string err;
    http_context_t *ctx = http_context_init(&tfd, "", "", "", false, err);
    assert(ctx && err == "");
    http_co_t *srv = http_init(ctx);
    int msg_count = 0;
    bool got_request2 = false;
    http_serve(srv, sv[0], { .timeout = 2000 }, [&](http_message_t *msg)
    {
        msg_count++;
        if (msg_count == 1)
        {
            assert(msg->error == "");
            assert(msg->status_line == "POST / HTTP/1.1\r\n");
            assert(msg->body == "{}");
            assert(msg->headers.find("content-type") != msg->headers.end());
            assert(msg->headers["content-length"] == "2");
            assert(msg->headers.find("connection") != msg->headers.end());
            http_reply(srv, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nOK");
        }
        else if (!got_request2 && msg->error == "")
        {
            got_request2 = true;
            assert(msg->status_line == "GET / HTTP/1.1\r\n");
            assert(msg->body == "");
            assert(msg->headers.find("content-type") == msg->headers.end());
            assert(msg->headers.find("content-length") == msg->headers.end());
            assert(msg->headers.find("connection") == msg->headers.end());
            assert(msg->headers["host"] == "test");
            http_reply(srv, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK");
        }
    });
    auto wait_for_response = [&](std::string & received, const std::string & expected)
    {
        timespec start, now;
        clock_gettime(CLOCK_MONOTONIC, &start);
        while (true)
        {
            pump(10);
            char buf[4096];
            ssize_t r;
            while ((r = recv(sv[1], buf, sizeof(buf), 0)) > 0)
                received.append(buf, r);
            if (received.find(expected) != std::string::npos)
                return;
            clock_gettime(CLOCK_MONOTONIC, &now);
            long elapsed_ms = (now.tv_sec-start.tv_sec)*1000 + (now.tv_nsec-start.tv_nsec)/1000000;
            if (elapsed_ms >= 500)
            {
                fprintf(stderr, "timeout waiting for '%s'; received '%s', msg_count=%d\n",
                    expected.c_str(), received.c_str(), msg_count);
                break;
            }
        }
    };
    const std::string req1 =
        "POST / HTTP/1.1\r\n"
        "Host: test\r\n"
        "Content-Type: application/json\r\n"
        "Content-Length: 2\r\n"
        "Connection: keep-alive\r\n"
        "\r\n"
        "{}";
    assert(send(sv[1], req1.data(), req1.size(), 0) == (ssize_t)req1.size());
    std::string received1;
    wait_for_response(received1, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nOK");
    assert(received1.find("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nOK") != std::string::npos);
    assert(msg_count == 1);
    const std::string req2 = "GET / HTTP/1.1\r\nHost: test\r\n\r\n";
    assert(send(sv[1], req2.data(), req2.size(), 0) == (ssize_t)req2.size());
    std::string received2;
    wait_for_response(received2, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK");
    assert(got_request2);
    assert(received2.find("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK") != std::string::npos);
    http_close(srv);
    http_destroy(srv);
    close(sv[1]);
    http_context_destroy(ctx);
    printf("test_server_keepalive_resets_headers passed\n");
}

static void test_body_timeout(const char *response_headers)
{
    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    assert(lfd >= 0);
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in addr = {};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    assert(bind(lfd, (sockaddr*)&addr, sizeof(addr)) == 0);
    socklen_t alen = sizeof(addr);
    assert(getsockname(lfd, (sockaddr*)&addr, &alen) == 0);
    assert(listen(lfd, 8) == 0);
    std::map<int, std::pair<bool, std::function<void(int, int)>>> handlers;
    timerfd_manager_t tfd(nullptr);
    tfd.set_fd_handler = [&](int fd, bool writable, std::function<void(int, int)> cb)
    {
        if (cb)
            handlers[fd] = { writable, std::move(cb) };
        else
            handlers.erase(fd);
    };
    std::string err;
    http_context_t *ctx = http_context_init(&tfd, "", "", "", false, err);
    assert(ctx && err == "");
    http_co_t *cli = http_init(ctx);
    std::string host = std::string("127.0.0.1:")+std::to_string(ntohs(addr.sin_port));
    std::string recv_err;
    bool done = false;
    http_request(cli, host, request, { .timeout = 100, .keepalive = true }, [&](http_message_t *msg)
    {
        recv_err = msg->error;
        done = true;
    });
    int sfd = accept(lfd, NULL, NULL);
    assert(sfd >= 0);
    assert(!handlers.empty());
    int cfd = handlers.begin()->first;
    auto on_event = [&](int events)
    {
        auto it = handlers.find(cfd);
        assert(it != handlers.end());
        auto cb = it->second.second;
        cb(cfd, events);
    };
    // Complete the TCP connection and send the request
    on_event(EPOLLOUT);
    std::string req;
    char rbuf[1024];
    while (req.find("\r\n\r\n") == std::string::npos)
    {
        ssize_t r = recv(sfd, rbuf, sizeof(rbuf), 0);
        assert(r > 0);
        req.append(rbuf, r);
    }
    // Send only the response headers, then stall the body
    assert(send(sfd, response_headers, strlen(response_headers), 0) == (ssize_t)strlen(response_headers));
    on_event(EPOLLIN);
    assert(!done);
    // The request timeout must still be armed while the body is incomplete
    tfd.tick((timespec){ .tv_sec = 1 });
    if (!done)
        fprintf(stderr, "error: request hung after response headers without body\n");
    assert(done);
    assert(recv_err.find("timed out") != std::string::npos);
    http_close(cli);
    http_destroy(cli);
    http_context_destroy(ctx);
    close(sfd);
    close(lfd);
}

int main(int narg, char *args[])
{
    test_sync_error_leaves_no_timer(FAIL_REQUEST);
    test_sync_error_leaves_no_timer(FAIL_REQUEST_NEXT_IN_CB);
    test_sync_error_leaves_no_timer(FAIL_WEBSOCKET);
    test_server_keepalive_resets_headers();
    test_body_timeout("HTTP/1.1 200 OK\r\nContent-Length: 42\r\nConnection: keep-alive\r\n\r\n");
    test_body_timeout("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n");
    return 0;
}
