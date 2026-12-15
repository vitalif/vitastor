// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

// A handshake message may arrive in several reads, and the data behind it (the first
// command of the connection) may arrive in the same read as its tail.
// msgr_handshake_t::handle() must consume exactly the message and leave the rest.
// Every message of the handshake is split at every position. Run: test_msgr_handshake

#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>

#include <string>
#include <vector>

#include "msgr_handshake.h"

// Self-signed EC P-384 certificate (the same as in test_msgr_kdf), used as the certificate
// of both sides and as the OSD CA
static const char *test_key =
    "-----BEGIN PRIVATE KEY-----\n"
    "MIG2AgEAMBAGByqGSM49AgEGBSuBBAAiBIGeMIGbAgEBBDA0CIkBTlNDaxTDbpc3\n"
    "2JBY4ofK7PfLDw4D2jEEQ/kTQRAXOobqFCjSqefm2Bbmz9yhZANiAAQZEaeZPB3z\n"
    "60xhhxxGYn2/qUgRXcoyPkGBzBXT54esK/qcuumFo1/uoB2+PTNT9lRqYO9s4xhC\n"
    "naDV653Ynp6J8O0AnyhzqDaxHIjG84yWlslTWZMyDvqAtp1ZsIPprSk=\n"
    "-----END PRIVATE KEY-----\n";

static const char *test_cert =
    "-----BEGIN CERTIFICATE-----\n"
    "MIIBwjCCAUegAwIBAgIUMTD1mUZ7KJZYC2m28V+S3Y3M2wkwCgYIKoZIzj0EAwIw\n"
    "GDEWMBQGA1UEAwwNdml0YXN0b3ItdGVzdDAgFw0yNjA5MzAxODM3NDJaGA8yMTI2\n"
    "MDkwNjE4Mzc0MlowGDEWMBQGA1UEAwwNdml0YXN0b3ItdGVzdDB2MBAGByqGSM49\n"
    "AgEGBSuBBAAiA2IABBkRp5k8HfPrTGGHHEZifb+pSBFdyjI+QYHMFdPnh6wr+py6\n"
    "6YWjX+6gHb49M1P2VGpg72zjGEKdoNXrndienonw7QCfKHOoNrEciMbzjJaWyVNZ\n"
    "kzIO+oC2nVmwg+mtKaNQME4wHQYDVR0OBBYEFLkMxzaAAbRTajF+q6HbCWjJtDkP\n"
    "MB8GA1UdIwQYMBaAFLkMxzaAAbRTajF+q6HbCWjJtDkPMAwGA1UdEwQFMAMBAf8w\n"
    "CgYIKoZIzj0EAwIDaQAwZgIxAJ0uH7Y2LmXKnRHSgYLqmpeKFqsvmbph3oWEOErX\n"
    "+NJK56FzMceivmjvMkt4WMa69wIxAO14TLCFZeESLltGwIzdM0hv/Iysiec88ip+\n"
    "OlW2PuLyhw8f/4HHp7Ooyu0ki3AHEA==\n"
    "-----END CERTIFICATE-----\n";

// Stands for the first command that the client sends right behind its last handshake message
static const char trailer[] = "next command";

static std::vector<uint8_t> take_out(msgr_handshake_i *hs)
{
    std::vector<uint8_t> out(hs->get_out(), hs->get_out()+hs->out_size());
    hs->eat_out(out.size());
    return out;
}

// Feed <msg> and the trailer to <hs> in two reads, the first one <split> bytes long
static void deliver(msgr_handshake_i *hs, const std::vector<uint8_t> & msg, size_t split, const char *name)
{
    std::vector<uint8_t> buf = msg;
    buf.insert(buf.end(), trailer, trailer+sizeof(trailer)-1);
    ssize_t r = hs->handle(buf.data(), split);
    if (r != (ssize_t)split)
    {
        printf("%s split at %zu: first read: handle() returned %zd, expected %zu (%s)\n",
            name, split, r, split, hs->get_error().c_str());
        exit(1);
    }
    r = hs->handle(buf.data()+split, buf.size()-split);
    if (r != (ssize_t)(msg.size()-split))
    {
        printf("%s split at %zu: second read: handle() returned %zd, expected %zu (%s)\n",
            name, split, r, msg.size()-split, hs->get_error().c_str());
        exit(1);
    }
}

// Run one handshake, the message number <split_msg> (0..2) is split at <split>
static void run(msgr_handshake_ctx_i *ctx, int split_msg, size_t split, size_t *msg_len)
{
    static const char *names[] = { "client init", "server reply", "client reply" };
    msgr_handshake_i *client = ctx->create();
    msgr_handshake_i *server = ctx->create();
    if (!client->init(false) || !server->init(true))
    {
        printf("handshake init failed: %s%s\n", client->get_error().c_str(), server->get_error().c_str());
        exit(1);
    }
    msgr_handshake_i *to[] = { server, client, server };
    msgr_handshake_i *from[] = { client, server, client };
    for (int i = 0; i < 3; i++)
    {
        std::vector<uint8_t> msg = take_out(from[i]);
        msg_len[i] = msg.size();
        // ECDSA signatures differ in length by a few bytes from run to run
        if (i == split_msg && split < msg.size())
        {
            deliver(to[i], msg, split, names[i]);
        }
        else
        {
            ssize_t r = to[i]->handle(msg.data(), msg.size());
            if (r != (ssize_t)msg.size())
            {
                printf("%s: handle() returned %zd, expected %zu (%s)\n", names[i], r, msg.size(), to[i]->get_error().c_str());
                exit(1);
            }
        }
    }
    if (!client->done() || !server->done() || client->out_size() || server->out_size())
    {
        printf("handshake is not finished\n");
        exit(1);
    }
    delete client;
    delete server;
}

int main(int narg, char *args[])
{
    msgr_handshake_ctx_i *ctx = msgr_handshake_ctx_i::create_ctx();
    if (!ctx->init(test_cert, test_key, test_cert, "", ""))
    {
        printf("handshake context init failed: %s\n", ctx->get_error().c_str());
        exit(1);
    }
    size_t msg_len[3];
    run(ctx, -1, 0, msg_len);
    size_t runs = 0;
    for (int i = 0; i < 3; i++)
    {
        for (size_t split = 1; split < msg_len[i]; split++)
        {
            run(ctx, i, split, msg_len);
            runs++;
        }
    }
    delete ctx;
    printf("OK: %zu split handshakes\n", runs);
    return 0;
}
