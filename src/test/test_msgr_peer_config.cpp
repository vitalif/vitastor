// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

// A malformed or mismatched SHOW_CONFIG reply must not be accepted as an OSD peer,
// even if check_config_hook accepts configs with missing fields. Run: test_msgr_peer_config

#undef NDEBUG
#include <assert.h>
#include <stdio.h>
#include <string.h>

#include <string>
#include <functional>

#include "messenger.h"
#include "osd_ops.h"
#include "timerfd_manager.h"

struct test_messenger_t : public osd_messenger_t
{
    void send_peer_config(osd_client_t *cl)
    {
        check_peer_config(cl);
    }

    void finish_long_read(osd_client_t *cl, int result)
    {
        handle_read(result, cl);
    }
};

static std::string valid_config(uint64_t osd_num, uint64_t protocol_version)
{
    return json11::Json(json11::Json::object {
        { "osd_num", osd_num },
        { "protocol_version", protocol_version },
        { "block_size", 4096 },
        { "bitmap_granularity", 4096 },
        { "immediate_commit", "all" },
        { "features", json11::Json::object { { "pg_locks", true }, { "tombstones", true } } },
    }).dump();
}

static void reply_config(osd_client_t *cl, const std::string & body)
{
    assert(cl->sent_ops.size() == 1);
    auto it = cl->sent_ops.begin();
    osd_op_t *op = it->second;
    cl->sent_ops.erase(it);
    assert(cl->write_ops.size() == 1 && cl->write_ops.front() == op);
    cl->write_ops.pop_front();
    free(op->buf);
    op->iov.reset();
    op->buf = malloc_or_die(body.size()+1);
    memcpy(op->buf, body.data(), body.size());
    ((char*)op->buf)[body.size()] = 0;
    op->reply.hdr.magic = SECONDARY_OSD_REPLY_MAGIC;
    op->reply.hdr.id = op->req.hdr.id;
    op->reply.hdr.opcode = OSD_OP_SHOW_CONFIG;
    op->reply.hdr.retval = body.size()+1;
    std::function<void(osd_op_t*)>(op->callback)(op);
}

static void check_case(const char *name, const std::string & body, bool hook_result,
    int expected_hook_calls, bool expected_accept)
{
    printf("%s\n", name);
    timerfd_manager_t tfd([](int, bool, std::function<void(int, int)>) {});
    test_messenger_t *msgr = new test_messenger_t();
    msgr->osd_num = 1;
    msgr->tfd = &tfd;
    msgr->repeer_pgs = [](osd_num_t) {};
    int hook_calls = 0;
    msgr->check_config_hook = [&](osd_client_t *cl, json11::Json conf)
    {
        hook_calls++;
        cl->enable_pg_locks = conf["features"]["pg_locks"].bool_value();
        cl->enable_tombstones = conf["features"]["tombstones"].bool_value();
        return hook_result;
    };
    const uint64_t client_id = msgr->next_client_id++;
    osd_client_t *cl = new osd_client_t();
    cl->client_id = client_id;
    cl->peer_state = PEER_CONNECTED;
    cl->osd_num = 2;
    msgr->clients[client_id] = cl;
    msgr->wanted_peers[2].address_list = json11::Json::array { "127.0.0.1" };
    msgr->send_peer_config(cl);
    reply_config(cl, body);
    assert(hook_calls == expected_hook_calls);
    if (expected_accept)
    {
        assert(msgr->clients.find(client_id) != msgr->clients.end());
        assert(msgr->osd_peers.size() == 1 && msgr->osd_peers.at(2) == cl);
        assert(msgr->wanted_peers.find(2) == msgr->wanted_peers.end());
        assert(cl->enable_pg_locks);
        assert(cl->enable_tombstones);
    }
    else
    {
        assert(msgr->clients.empty());
        assert(msgr->osd_peers.empty());
    }
    delete msgr;
}

static void test_long_data_checksum_mismatch()
{
    printf("long data checksum mismatch disconnects client\n");
    timerfd_manager_t tfd([](int, bool, std::function<void(int, int)>) {});
    test_messenger_t *msgr = new test_messenger_t();
    msgr->osd_num = 1;
    msgr->tfd = &tfd;
    msgr->repeer_pgs = [](osd_num_t) {};
    const uint64_t client_id = msgr->next_client_id++;
    osd_client_t *cl = new osd_client_t();
    cl->client_id = client_id;
    cl->peer_state = PEER_CONNECTED;
    cl->peer_fd = -1;
    cl->refs = 2; // read request reference + one more (in-flight send) keeping the client alive
    cl->in_buf = (uint8_t*)malloc_or_die(65536);
    cl->proto_csum_status = MSGR_CSUM_FULL;
    cl->read_op = new osd_op_t();
    cl->read_op->op_type = OSD_OP_IN;
    cl->read_op_pos = OSD_PACKET_SIZE;
    cl->read_op_size = 0;
    cl->read_csum_state = XXH3_createState();
    XXH3_64bits_reset(cl->read_csum_state);
    cl->read_op->csum = XXH3_64bits_digest(cl->read_csum_state) ^ 1;
    cl->read_iov.iov_base = (uint8_t*)1; // direct receive path
    cl->read_msg.msg_iovlen = 1;
    msgr->clients[client_id] = cl;
    msgr->finish_long_read(cl, 1);
    assert(cl->io_error);
    assert(cl->read_msg.msg_iovlen == 0);
    assert(cl->peer_state == PEER_STOPPED);
    delete msgr;
}

int main(int narg, char *args[])
{
    check_case("malformed JSON rejected", "{", true, 0, false);
    check_case("wrong osd_num rejected", valid_config(3, OSD_PROTOCOL_VERSION), true, 0, false);
    check_case("wrong protocol_version rejected", valid_config(2, OSD_PROTOCOL_VERSION+1), true, 0, false);
    check_case("hook rejection disconnects peer", valid_config(2, OSD_PROTOCOL_VERSION), false, 1, false);
    check_case("valid config accepted", valid_config(2, OSD_PROTOCOL_VERSION), true, 1, true);
    // Local-only options must not be overridden by etcd global or OSD configs,
    // even though find_str_array() uses a binary search over a sorted array
    auto file_cfg = json11::Json::object {
        { "min_zerocopy_send_size", -1 },
        { "log_level", 1 },
    };
    auto global_cfg = json11::Json::object {
        { "min_zerocopy_send_size", 32768 },
        { "log_level", 2 },
    };
    auto osd_cfg = json11::Json::object {
        { "min_zerocopy_send_size", 65536 },
        { "log_level", 3 },
    };
    auto merged = osd_messenger_t::merge_configs({}, file_cfg, global_cfg, osd_cfg);
    assert(merged["min_zerocopy_send_size"].int64_value() == -1);
    assert(merged["log_level"].int64_value() == 3);
    // ...but CLI config still overrides the local file value
    auto cli_cfg = json11::Json::object {
        { "min_zerocopy_send_size", 0 },
    };
    merged = osd_messenger_t::merge_configs(cli_cfg, file_cfg, global_cfg, osd_cfg);
    assert(merged["min_zerocopy_send_size"].int64_value() == 0);
    test_long_data_checksum_mismatch();
    printf("OK\n");
    return 0;
}
