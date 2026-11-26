// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#undef NDEBUG
#include <assert.h>
#include <stdio.h>

#include "http_client.h"
#include "timerfd_manager.h"

static const std::string request = "GET / HTTP/1.1\r\nHost: test\r\nConnection: keep-alive\r\n\r\n";

// A request that fails inside http_request() must not leave its timeout timer armed.
// TCP connect() to a multicast address fails at once with ENETUNREACH on Linux.
// The leftover timer used to fail the client's next request with a false timeout
// (or run on a freed client when the failed request's callback closed it)
static void test_sync_error_leaves_no_timer()
{
    printf("test_sync_error_leaves_no_timer\n");
    // Timers fire only on tick(), sockets are never polled
    timerfd_manager_t tfd(nullptr);
    tfd.set_fd_handler = [](int, bool, std::function<void(int, int)>) {};
    std::string err;
    http_context_t *ctx = http_context_init(&tfd, "", "", "", false, err);
    assert(ctx && err == "");
    http_co_t *cli = http_init(ctx);

    std::string err1;
    http_request(cli, "224.0.0.1:1", request, { .timeout = 1000, .keepalive = true }, [&](http_message_t *msg)
    {
        err1 = msg->error;
    });
    assert(err1 != "");

    // Stays connecting: only its own 5 s timeout can end it
    std::string err2;
    http_request(cli, "127.0.0.1:1", request, { .timeout = 5000, .keepalive = true }, [&](http_message_t *msg)
    {
        err2 = msg->error;
    });
    tfd.tick((timespec){ .tv_sec = 2 });
    assert(err2 == "");
    tfd.tick((timespec){ .tv_sec = 4 });
    assert(err2 == "HTTP request timed out");

    http_close(cli);
    http_destroy(cli);
    http_context_destroy(ctx);
    printf("test_sync_error_leaves_no_timer passed\n");
}

int main(int narg, char *args[])
{
    test_sync_error_leaves_no_timer();
    return 0;
}
