// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#undef NDEBUG
#include <assert.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

#include <openssl/rand.h>

#include "etcd_state_client_mock.h"
#include "cluster_client_impl.h"
#include "msgr_encrypt.h"

class cluster_client_test_t
{
public:
    static void continue_ops(cluster_client_t *cli)
    {
        cli->continue_ops(cli->client_retry_interval);
    }

    static void test_vault();
    static void test_vault_no_url();
    static void test_crosspool_icache_children();
    static std::shared_ptr<inode_cache_t> get_icache(cluster_client_t *cli, inode_t ino)
    {
        return cli->inode_cache_get(ino);
    }
};

void configure_single_pg_pool(etcd_state_client_mock_t *mock, const char *immediate_commit = "none")
{
    mock->set("/vitastor/config/pools", json11::Json::object {
        { "1", json11::Json::object {
            { "name", "hddpool" },
            { "scheme", "replicated" },
            { "pg_size", 2 },
            { "pg_minsize", 1 },
            { "pg_count", 1 },
            { "failure_domain", "osd" },
            { "immediate_commit", immediate_commit },
        } }
    });
    mock->set("/vitastor/pg/config", json11::Json::object {
        { "items", json11::Json::object {
            { "1", json11::Json::object {
                { "1", json11::Json::object {
                    { "osd_set", json11::Json::array { 1, 2 } },
                    { "primary", 1 },
                } }
            } }
        } }
    });
    mock->set("/vitastor/pg/state/1/1", json11::Json::object {
        { "peers", json11::Json::array { 1, 2 } },
        { "primary", 1 },
        { "state", json11::Json::array { "active" } },
    });
}

int *test_write(cluster_client_t *cli, uint64_t offset, uint64_t len, uint8_t c, std::function<void()> cb = NULL, bool instant = false,
    uint64_t inode = 0x1000000000001)
{
    printf("Post write %jx+%jx\n", offset, len);
    int *r = new int;
    *r = instant ? -1001 : -1000;
    cluster_op_t *op = new cluster_op_t();
    op->opcode = OSD_OP_WRITE;
    op->inode = inode;
    op->offset = offset;
    op->len = len;
    op->iov.push_back(malloc_or_die(len), len);
    memset(op->iov.buf[0].iov_base, c, len);
    op->callback = [r, cb](cluster_op_t *op)
    {
        if (*r == -1000)
            printf("Error: Not allowed to complete yet\n");
        assert(*r != -1000);
        assert(op->retval == op->len || op->retval < 0);
        *r = op->retval == op->len ? 1 : op->retval;
        free(op->iov.buf[0].iov_base);
        printf("Done write %jx+%jx r=%d\n", op->offset, op->len, op->retval);
        delete op;
        if (cb != NULL)
            cb();
    };
    cli->execute(op);
    if (instant)
    {
        long res = *r;
        assert(*r >= 0);
        delete r;
        return (int*)res;
    }
    return r;
}

int *test_read(cluster_client_t *cli, uint64_t offset, uint64_t len, std::function<void()> cb = NULL)
{
    printf("Post read %jx+%jx\n", offset, len);
    int *r = new int;
    *r = -1000;
    cluster_op_t *op = new cluster_op_t();
    op->opcode = OSD_OP_READ;
    op->inode = 0x1000000000001;
    op->offset = offset;
    op->len = len;
    op->iov.push_back(malloc_or_die(len), len);
    op->callback = [r, cb](cluster_op_t *op)
    {
        if (*r == -1000)
            printf("Error: Not allowed to complete yet\n");
        assert(*r != -1000);
        assert(op->retval == op->len || op->retval < 0);
        *r = op->retval == op->len ? 1 : op->retval;
        free(op->iov.buf[0].iov_base);
        printf("Done read %jx+%jx r=%d\n", op->offset, op->len, op->retval);
        delete op;
        if (cb != NULL)
            cb();
    };
    cli->execute(op);
    return r;
}

int *test_sync(cluster_client_t *cli)
{
    printf("Post sync\n");
    int *r = new int;
    *r = -1000;
    cluster_op_t *op = new cluster_op_t();
    op->opcode = OSD_OP_SYNC;
    op->callback = [r](cluster_op_t *op)
    {
        if (*r == -1000)
            printf("Error: Not allowed to complete yet\n");
        assert(*r != -1000);
        *r = op->retval == 0 ? 1 : 0;
        printf("Done sync r=%d\n", op->retval);
        delete op;
    };
    cli->execute(op);
    return r;
}

void can_complete(int *r)
{
    // Allow the operation to proceed so the test verifies
    // that it doesn't complete earlier than expected
    *r = -1001;
}

#define check_completed(r) { assert(*(r) == 1); delete (r); }

void pretend_connected(osd_messenger_t *msgr, osd_num_t osd_num)
{
    printf("OSD %ju connected\n", osd_num);
    auto cl = new osd_client_t();
    cl->client_id = msgr->next_client_id++;
    cl->osd_num = osd_num;
    cl->peer_fd = -1;
    cl->peer_state = PEER_CONNECTED;
    msgr->osd_peers[osd_num] = cl;
    msgr->clients[cl->client_id] = cl;
    msgr->wanted_peers.erase(osd_num);
    msgr->repeer_pgs(osd_num);
}

void pretend_disconnected(osd_messenger_t *msgr, osd_num_t osd_num)
{
    printf("OSD %ju disconnected\n", osd_num);
    msgr->stop_client(msgr->osd_peers.at(osd_num)->client_id);
}

void pretend_connected(cluster_client_t *cli, osd_num_t osd_num)
{
    pretend_connected(cli->msgr, osd_num);
}

void pretend_disconnected(cluster_client_t *cli, osd_num_t osd_num)
{
    pretend_disconnected(cli->msgr, osd_num);
}

#define check_disconnected(cli, osd_num) {\
    if (cli->msgr->osd_peers.find(osd_num) != cli->msgr->osd_peers.end())\
    {\
        printf("OSD %ju not disconnected as it ought to be\n", (uint64_t)osd_num);\
        assert(0);\
    }\
}

#define check_op_count(cli, osd_num, ops) {\
    osd_client_t *cl = cli->msgr->osd_peers.at(osd_num);\
    int real_ops = cl->sent_ops.size();\
    if (real_ops != ops)\
    {\
        printf("error: %d ops expected, but %d queued\n", ops, real_ops);\
        assert(0);\
    }\
}

osd_op_t *find_op(cluster_client_t *cli, osd_num_t osd_num, uint64_t opcode, uint64_t offset, uint64_t len)
{
    osd_client_t *cl = cli->msgr->osd_peers.at(osd_num);
    auto op_it = cl->sent_ops.begin();
    while (op_it != cl->sent_ops.end())
    {
        auto op = op_it->second;
        if (op->req.hdr.opcode == opcode && (opcode == OSD_OP_SYNC ||
            op->req.rw.inode == 0x1000000000001 && op->req.rw.offset == offset && op->req.rw.len == len))
        {
            return op;
        }
        op_it++;
    }
    op_it = cl->sent_ops.begin();
    while (op_it != cl->sent_ops.end())
    {
        printf("Found opcode %ju offset %jx size %x\n", op_it->second->req.hdr.opcode, op_it->second->req.rw.offset, op_it->second->req.rw.len);
        op_it++;
    }
    printf("Not found opcode %ju offset %jx size %jx\n", opcode, offset, len);
    return NULL;
}

void pretend_op_completed(cluster_client_t *cli, osd_op_t *op, int64_t retval)
{
    assert(op);
    printf("Pretend completed %s %jx+%x\n", op->req.hdr.opcode == OSD_OP_SYNC
        ? "sync" : (op->req.hdr.opcode == OSD_OP_WRITE ? "write" : "read"), op->req.rw.offset, op->req.rw.len);
    uint64_t op_id = op->req.hdr.id;
    uint64_t client_id = op->client_id;
    cli->msgr->clients[client_id]->sent_ops.erase(op_id);
    op->reply.hdr.magic = SECONDARY_OSD_REPLY_MAGIC;
    op->reply.hdr.id = op->req.hdr.id;
    op->reply.hdr.opcode = op->req.hdr.opcode;
    op->reply.hdr.retval = retval < 0 ? retval : (op->req.hdr.opcode == OSD_OP_SYNC ? 0 : op->req.rw.len);
    // Copy lambda to be unaffected by `delete op`
    std::function<void(osd_op_t*)>(op->callback)(op);
}

void test1()
{
    json11::Json config;
    timerfd_manager_t *tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, config, std::unique_ptr<etcd_state_client_t>(mock));

    int *r1 = test_write(cli, 0, 4096, 0x55);
    configure_single_pg_pool(mock);
    mock->resume();
    pretend_connected(cli, 1);
    can_complete(r1);
    check_op_count(cli, 1, 1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0, 4096), 0);
    check_completed(r1);
    r1 = test_write(cli, 4096, 4096, 0x56);
    can_complete(r1);
    check_op_count(cli, 1, 1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 4096, 4096), 0);
    check_completed(r1);
    pretend_disconnected(cli, 1);
    int *r2 = test_sync(cli);
    pretend_connected(cli, 1);
    check_op_count(cli, 1, 1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0, 8192), 0);
    check_op_count(cli, 1, 1);
    can_complete(r2);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_SYNC, 0, 0), 0);
    check_completed(r2);
    // Check that the client doesn't repeat operations once more
    pretend_disconnected(cli, 1);
    pretend_connected(cli, 1);
    check_op_count(cli, 1, 0);

    // Case:
    // Write(1) -> Complete Write(1) -> Overwrite(2) -> Complete Write(2)
    // -> Overwrite(3) -> Drop OSD connection -> Reestablish OSD connection
    // -> Complete All Posted Writes -> Sync -> Complete Sync
    // The resulting state of the block must be (3) over (2) over (1).
    // I.e. the part overwritten by (3) must remain as in (3) and so on.

    // More interesting case:
    // Same, but both Write(2) and Write(3) must consist of two parts:
    // one from an OSD 2 that drops connection and other from OSD 1 that doesn't.
    // The idea is that if the whole Write(2) is repeated when OSD 2 drops connection
    // then it may also overwrite a part in OSD 1 which shouldn't be overwritten.

    // Another interesting case:
    // A new operation added during replay (would also break with the previous implementation)

    r1 = test_write(cli, 0, 0x10000, 0x56);
    can_complete(r1);
    check_op_count(cli, 1, 1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0, 0x10000), 0);
    check_completed(r1);

    r1 = test_write(cli, 0xE000, 0x4000, 0x57);
    can_complete(r1);
    check_op_count(cli, 1, 1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0xE000, 0x4000), 0);
    check_completed(r1);

    r1 = test_write(cli, 0x10000, 0x4000, 0x58);

    pretend_disconnected(cli, 1);
    pretend_connected(cli, 1);
    cluster_client_test_t::continue_ops(cli);

    // Check replay
    {
        uint64_t replay_start = UINT64_MAX;
        uint64_t replay_end = 0;
        std::vector<osd_op_t*> replay_ops;
        auto osd_cl = cli->msgr->osd_peers.at(1);
        for (auto & op_p: osd_cl->sent_ops)
        {
            auto op = op_p.second;
            assert(op->req.hdr.opcode == OSD_OP_WRITE);
            uint64_t offset = op->req.rw.offset;
            if (op->req.rw.offset < replay_start)
                replay_start = op->req.rw.offset;
            if (op->req.rw.offset+op->req.rw.len > replay_end)
                replay_end = op->req.rw.offset+op->req.rw.len;
            for (int buf_idx = 0; buf_idx < op->iov.count; buf_idx++)
            {
                for (int i = 0; i < op->iov.buf[buf_idx].iov_len; i++, offset++)
                {
                    uint8_t c = offset < 0xE000 ? 0x56 : (offset < 0x10000 ? 0x57 : 0x58);
                    if (((uint8_t*)op->iov.buf[buf_idx].iov_base)[i] != c)
                    {
                        printf("Write replay: mismatch at %ju (expected %02x, have %02x)\n", offset-op->req.rw.offset,
                            c, ((uint8_t*)op->iov.buf[buf_idx].iov_base)[i]);
                        goto fail;
                    }
                }
            }
        fail:
            assert(offset == op->req.rw.offset+op->req.rw.len);
            replay_ops.push_back(op);
        }
        if (replay_start != 0 || replay_end != 0x14000)
        {
            printf("Write replay: range mismatch: 0x%jx-0x%jx (expected 0-0x14000)\n", replay_start, replay_end);
            assert(0);
        }
        for (auto op: replay_ops)
        {
            pretend_op_completed(cli, op, 0);
        }
    }
    // Check that the following write finally proceeds
    check_op_count(cli, 1, 1);
    can_complete(r1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0x10000, 0x4000), 0);
    check_completed(r1);
    check_op_count(cli, 1, 0);

    // Check sync
    r2 = test_sync(cli);
    can_complete(r2);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_SYNC, 0, 0), 0);
    check_completed(r2);

    // Check disconnect during write
    r1 = test_write(cli, 0, 4096, 0x59);
    check_op_count(cli, 1, 1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0, 0x1000), -EPIPE);
    check_disconnected(cli, 1);
    pretend_connected(cli, 1);
    cluster_client_test_t::continue_ops(cli);
    check_op_count(cli, 1, 1);
    can_complete(r1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0, 0x1000), 0);
    check_completed(r1);

    // Check disconnect inside operation callback (reenterability)
    // Probably doesn't happen too often, but possible in theory
    r1 = test_write(cli, 0, 0x1000, 0x60, [cli]()
    {
        pretend_disconnected(cli, 1);
    });
    r2 = test_write(cli, 0x1000, 0x1000, 0x61);
    check_op_count(cli, 1, 2);
    can_complete(r1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0, 0x1000), 0);
    check_completed(r1);
    check_disconnected(cli, 1);
    pretend_connected(cli, 1);
    cluster_client_test_t::continue_ops(cli);
    check_op_count(cli, 1, 1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0, 0x1000), 0);
    check_op_count(cli, 1, 1);
    can_complete(r2);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0x1000, 0x1000), 0);
    check_completed(r2);

    // Free client
    delete cli;
    delete tfd;
    printf("[ok] write replay test\n");
}

void test2()
{
    writeback_cache_t *wb = new writeback_cache_t();
    cluster_op_t *op = new cluster_op_t();
    op->opcode = OSD_OP_WRITE;
    op->inode = 1;
    op->offset = 0;
    op->len = 4096;
    op->iov.push_back(malloc_or_die(4096*1024), 4096);
    // 0-4k = 0x55
    memset(op->iov.buf[0].iov_base, 0x55, op->iov.buf[0].iov_len);
    wb->copy_write(op, CACHE_WRITTEN);
    // 8k-12k = 0x66
    op->offset = 8192;
    memset(op->iov.buf[0].iov_base, 0x66, op->iov.buf[0].iov_len);
    wb->copy_write(op, CACHE_WRITTEN);
    // 4k-1M+4k = 0x77
    op->len = op->iov.buf[0].iov_len = 1048576;
    op->offset = 4096;
    memset(op->iov.buf[0].iov_base, 0x77, op->iov.buf[0].iov_len);
    wb->copy_write(op, CACHE_WRITTEN);
    // check it
    assert(wb->dirty_buffers.size() == 2);
    auto uit = wb->dirty_buffers.begin();
    int i;
    assert(uit->first.inode == 1);
    assert(uit->first.stripe == 0);
    assert(uit->second.len == 4096);
    for (i = 0; i < uit->second.len && ((uint8_t*)uit->second.buf)[i] == 0x55; i++) {}
    assert(i == uit->second.len);
    uit++;
    assert(uit->first.inode == 1);
    assert(uit->first.stripe == 4096);
    assert(uit->second.len == 1048576);
    for (i = 0; i < uit->second.len && ((uint8_t*)uit->second.buf)[i] == 0x77; i++) {}
    assert(i == uit->second.len);
    uit++;
    // free memory
    free(op->iov.buf[0].iov_base);
    delete op;
    delete wb;
    printf("[ok] copy_write test\n");
}

void test_writeback()
{
    json11::Json config = json11::Json::object {
        { "client_enable_writeback", true },
        { "client_writeback_allowed", true },
        { "client_max_buffered_bytes", 1024*1024 },
        { "client_max_buffered_ops", 2 },
        { "client_max_writeback_iodepth", 2 },
        { "client_max_dirty_bytes", 1024*1024 },
        { "client_max_dirty_ops", 2 },
    };
    timerfd_manager_t *tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, config, std::unique_ptr<etcd_state_client_t>(mock));

    configure_single_pg_pool(mock);
    mock->resume();
    pretend_connected(cli, 1);

    // Check that 3 consecutive writes are merged by writeback
    assert((long)test_write(cli, 0, 4096, 0x55, NULL, true) == 1);
    check_op_count(cli, 1, 0);
    assert((long)test_write(cli, 4096, 4096, 0x55, NULL, true) == 1);
    check_op_count(cli, 1, 0);
    assert((long)test_write(cli, 8192, 4096, 0x55, NULL, true) == 1);
    check_op_count(cli, 1, 0);

    assert((long)test_write(cli, 1024*1024, 4096, 0x66, NULL, true) == 1);
    check_op_count(cli, 1, 0);

    // 3rd and 4th writes should trigger 1 writeback each
    assert((long)test_write(cli, 2*1024*1024, 4096, 0x66, NULL, true) == 1);
    check_op_count(cli, 1, 1);
    assert((long)test_write(cli, 3*1024*1024, 4096, 0x66, NULL, true) == 1);
    check_op_count(cli, 1, 2);

    // 5th write should be postponed until at least 1 writeback is completed
    int *r1 = test_write(cli, 4*1024*1024, 4096, 0x67, NULL);
    check_op_count(cli, 1, 2);
    can_complete(r1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0, 3*4096), 0);
    check_completed(r1);
    // autosync because max_dirty_ops=2, flush waits for sync
    check_op_count(cli, 1, 1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 1024*1024, 4096), 0);
    check_op_count(cli, 1, 1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_SYNC, 0, 0), 0);
    check_op_count(cli, 1, 1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 2*1024*1024, 4096), 0);
    check_op_count(cli, 1, 0);

    int *r2 = test_sync(cli);
    check_op_count(cli, 1, 1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 3*1024*1024, 4096), 0);
    check_op_count(cli, 1, 1);
    // autosync because max_dirty_ops=2, flush waits for sync
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_SYNC, 0, 0), 0);
    check_op_count(cli, 1, 1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 4*1024*1024, 4096), 0);
    check_op_count(cli, 1, 1);
    can_complete(r2);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_SYNC, 0, 0), 0);
    check_completed(r2);

    // Check cutting of the beginning and end
    assert((long)test_write(cli, 0, 32768, 0x55, NULL, true) == 1);
    check_op_count(cli, 1, 0);
    assert((long)test_write(cli, 32768, 32768, 0x56, NULL, true) == 1);
    check_op_count(cli, 1, 0);
    assert((long)test_write(cli, 16384, 32768, 0x57, NULL, true) == 1);
    check_op_count(cli, 1, 0);
    assert((long)test_write(cli, 16384+4096, 32768-4096, 0x58, NULL, true) == 1);
    check_op_count(cli, 1, 0);
    r2 = test_sync(cli);
    check_op_count(cli, 1, 1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0, 65536), 0);
    check_op_count(cli, 1, 1);
    can_complete(r2);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_SYNC, 0, 0), 0);
    check_completed(r2);

    // Free client
    delete cli;
    delete tfd;
    printf("[ok] writeback test\n");
}

static void copy_write_for_test(writeback_cache_t *wb, uint64_t offset, uint64_t len, int state, uint64_t new_flush_id)
{
    void *buf = malloc_or_die(len);
    cluster_op_t *op = new cluster_op_t();
    op->opcode = OSD_OP_WRITE;
    op->inode = 0x1000000000001;
    op->offset = offset;
    op->len = len;
    op->iov.push_back(buf, len);
    wb->copy_write(op, state, new_flush_id);
    delete op;
    free(buf);
}

void test_writeback_merge()
{
    writeback_cache_t *wb = new writeback_cache_t;
    // [1000..3000]
    copy_write_for_test(wb, 1000, 2000, CACHE_DIRTY, 0);
    assert(wb->writeback_bytes == 2000);
    assert(wb->writeback_queue_size == 1);
    // [1000..3000][3000..4000]
    copy_write_for_test(wb, 3000, 1000, CACHE_DIRTY, 0);
    assert(wb->writeback_bytes == 3000);
    assert(wb->writeback_queue_size == 1);
    // [1000..3000][3000..4000], [5000..6000]
    copy_write_for_test(wb, 5000, 1000, CACHE_DIRTY, 0);
    assert(wb->writeback_bytes == 4000);
    assert(wb->writeback_queue_size == 2);
    // [1000..2500], [3500..4000], [5000..6000]
    copy_write_for_test(wb, 2500, 1000, CACHE_WRITTEN, 0);
    assert(wb->writeback_bytes == 3000);
    assert(wb->writeback_queue_size == 3);
    // [1000..2500], [3500..4000][4000...5000][5000..6000]
    copy_write_for_test(wb, 4000, 1000, CACHE_DIRTY, 0);
    assert(wb->writeback_bytes == 4000);
    assert(wb->writeback_queue_size == 2);
    // [1000..2500], [3500..4500][4500...5000][5000..6000]
    copy_write_for_test(wb, 3500, 1000, CACHE_DIRTY, 0);
    assert(wb->writeback_bytes == 4000);
    assert(wb->writeback_queue_size == 2);
    // [1000..2500], [3500..4500], [5000..6000]
    copy_write_for_test(wb, 4500, 500, CACHE_WRITTEN, 0);
    assert(wb->writeback_bytes == 3500);
    assert(wb->writeback_queue_size == 3);
    // [1000..2500][2500..3500][3500..4500], [5000..6000]
    copy_write_for_test(wb, 2500, 1000, CACHE_DIRTY, 0);
    assert(wb->writeback_bytes == 4500);
    assert(wb->writeback_queue_size == 2);
    // [1000..2500][2500..3500][3500..4500], [5500..6000]
    copy_write_for_test(wb, 5000, 500, CACHE_WRITTEN, 0);
    assert(wb->writeback_bytes == 4000);
    assert(wb->writeback_queue_size == 2);
    // [1000..2500][2500..3500][3500..4000], [5500..6000]
    copy_write_for_test(wb, 4000, 1000, CACHE_WRITTEN, 0);
    assert(wb->writeback_bytes == 3500);
    assert(wb->writeback_queue_size == 2);
    // [1000..2500][2500..3500][3500..4000][4000..5500][5500..6000]
    copy_write_for_test(wb, 4000, 1500, CACHE_DIRTY, 0);
    assert(wb->writeback_bytes == 5000);
    assert(wb->writeback_queue_size == 1);
    delete wb;
    printf("[ok] writeback merge test\n");
}

// Verifies that writeback_queue contains an entry for each sequence of
// CACHE_DIRTY buffers, otherwise flushing never reaches it
static void check_writeback_queued(writeback_cache_t *wb)
{
    int runs = 0;
    int not_queued = 0;
    auto it = wb->dirty_buffers.begin();
    while (it != wb->dirty_buffers.end())
    {
        if (it->second.state != CACHE_DIRTY)
        {
            it++;
            continue;
        }
        auto run_start = it;
        uint64_t expected_next = run_start->first.stripe;
        bool expected_is_del = (run_start->second.buf == NULL);
        auto run_end = it;
        while (run_end != wb->dirty_buffers.end() &&
            run_end->second.state == CACHE_DIRTY &&
            run_end->first.inode == run_start->first.inode &&
            run_end->first.stripe == expected_next &&
            (run_end->second.buf == NULL) == expected_is_del)
        {
            expected_next = run_end->first.stripe + run_end->second.len;
            run_end++;
        }
        runs++;
        bool queued = false;
        for (auto & a: wb->writeback_queue)
        {
            if (a.inode == run_start->first.inode &&
                a.stripe >= run_start->first.stripe &&
                a.stripe < expected_next)
            {
                queued = true;
                break;
            }
        }
        if (!queued)
        {
            printf("FAIL: CACHE_DIRTY inode %jx range %ju-%ju is missing from the writeback queue\n",
                run_start->first.inode, run_start->first.stripe, expected_next);
            not_queued++;
        }
        it = run_end;
    }
    assert(!not_queued);
    assert(wb->writeback_queue_size == runs);
}

void test_writeback_queue_split()
{
    // Regression test for the future case of client_enable_writeback disabled at runtime
    writeback_cache_t *wb = new writeback_cache_t;
    // CACHE_DIRTY [1000..5000] -- buffered with writeback on
    copy_write_for_test(wb, 1000, 4000, CACHE_DIRTY, 0);
    assert(wb->writeback_queue_size == 1);
    check_writeback_queued(wb);
    // CACHE_DIRTY [10000..14000] -- buffered with writeback on
    copy_write_for_test(wb, 10000, 4000, CACHE_DIRTY, 0);
    assert(wb->writeback_queue_size == 2);
    check_writeback_queued(wb);
    // CACHE_DIRTY [20000..24000] -- buffered with writeback on
    copy_write_for_test(wb, 20000, 4000, CACHE_DIRTY, 0);
    assert(wb->writeback_queue_size == 3);
    check_writeback_queued(wb);
    // Writeback is now off; a CACHE_REPEATING write at [2000..3000] splits the run:
    // [1000..2000] CACHE_DIRTY, [2000..3000] CACHE_REPEATING, [3000..5000] CACHE_DIRTY
    // The right half [3000..5000] must have its own anchor in writeback_queue.
    copy_write_for_test(wb, 2000, 1000, CACHE_REPEATING, 1);
    assert(wb->dirty_buffers.size() == 5);
    assert(wb->writeback_queue_size == 4);
    check_writeback_queued(wb);
    // Second split - only the end part is left
    copy_write_for_test(wb, 10000, 1000, CACHE_REPEATING, 1);
    assert(wb->dirty_buffers.size() == 6);
    assert(wb->writeback_queue_size == 4);
    check_writeback_queued(wb);
    // Third split - only the beginning part is left
    copy_write_for_test(wb, 23000, 1000, CACHE_REPEATING, 1);
    assert(wb->dirty_buffers.size() == 7);
    assert(wb->writeback_queue_size == 4);
    check_writeback_queued(wb);
    delete wb;
    printf("[ok] test_writeback_queue_split\n");
}

void test_deoptimize_snapshot_read()
{
    json11::Json config = json11::Json::object {
        { "client_enable_writeback", true },
        { "client_writeback_allowed", true },
        { "client_max_buffered_bytes", 1024*1024 },
        { "client_max_buffered_ops", 4 },
        { "client_max_writeback_iodepth", 2 },
        { "client_max_dirty_bytes", 1024*1024 },
        { "client_max_dirty_ops", 4 },
    };
    timerfd_manager_t *tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, config, std::unique_ptr<etcd_state_client_t>(mock));

    configure_single_pg_pool(mock);
    // Snapshot chain in the same pool: child -> parent
    mock->set("/vitastor/config/inode/1/1", json11::Json::object {
        { "name", "parent" },
    });
    mock->set("/vitastor/config/inode/1/2", json11::Json::object {
        { "name", "child" },
        { "parent_id", 1 },
    });
    mock->resume();
    pretend_connected(cli, 1);

    uint64_t parent_inode = 0x1000000000001;
    uint64_t child_inode  = 0x1000000000002;

    // Buffer a write to the parent inode via the writeback cache at [0, 0x1000].
    // test_write() uses inode 0x1000000000001 by default which matches parent_inode.
    assert((long)test_write(cli, 0, 0x1000, 0x55, NULL, true) == 1);
    check_op_count(cli, 1, 0);

    // Case 1: read from the child at a range that does NOT overlap the dirty
    // parent range. has_dirty(parent, 0x2000, 0x1000) is false, so
    // deoptimise_snapshot stays off and the read is issued with meta_revision
    // set - the server performs the chain read itself.
    {
        cluster_op_t *op = new cluster_op_t();
        op->opcode = OSD_OP_READ;
        op->inode = child_inode;
        op->offset = 0x2000;
        op->len = 0x1000;
        op->iov.push_back(malloc_or_die(op->len), op->len);
        int done = 0;
        op->callback = [&done](cluster_op_t *op)
        {
            assert(op->retval == (int)op->len);
            free(op->iov.buf[0].iov_base);
            delete op;
            done = 1;
        };
        cli->execute(op);
        check_op_count(cli, 1, 1);
        auto cl = cli->msgr->osd_peers.at(1);
        osd_op_t *read_op = cl->sent_ops.begin()->second;
        assert(read_op->req.hdr.opcode == OSD_OP_READ);
        assert(read_op->req.rw.inode == child_inode);
        assert(read_op->req.rw.offset == 0x2000);
        assert(read_op->req.rw.len == 0x1000);
        // Not deoptimised: meta_revision is set so the OSD chain-reads on the server side
        assert(read_op->req.rw.meta_revision != 0);
        pretend_op_completed(cli, read_op, 0);
        assert(done == 1);
    }
    check_op_count(cli, 1, 0);

    // Case 2: read from the child at a range that OVERLAPS the dirty parent
    // range. has_dirty(parent, 0, 0x1000) is true, so deoptimise_snapshot is
    // set. The child read is issued with meta_revision == 0 (otherwise the
    // OSD would chain-read past the parent layer and return stale data).
    // After the child read completes the client walks the chain to the parent
    // itself, and the parent's data is fully satisfied from the writeback
    // cache - no OSD read is sent for the parent inode.
    {
        cluster_op_t *op = new cluster_op_t();
        op->opcode = OSD_OP_READ;
        op->inode = child_inode;
        op->offset = 0;
        op->len = 0x1000;
        op->iov.push_back(malloc_or_die(op->len), op->len);
        memset(op->iov.buf[0].iov_base, 0, op->len);
        uint8_t *rd_buf = (uint8_t*)op->iov.buf[0].iov_base;
        uint64_t rd_len = op->len;
        int done = 0;
        op->callback = [&done, rd_buf, rd_len](cluster_op_t *op)
        {
            assert(op->retval == (int)op->len);
            for (uint64_t i = 0; i < rd_len; i++)
                assert(rd_buf[i] == 0x55);
            free(op->iov.buf[0].iov_base);
            delete op;
            done = 1;
        };
        cli->execute(op);
        check_op_count(cli, 1, 1);
        auto cl = cli->msgr->osd_peers.at(1);
        osd_op_t *read_op = cl->sent_ops.begin()->second;
        assert(read_op->req.hdr.opcode == OSD_OP_READ);
        assert(read_op->req.rw.inode == child_inode);
        assert(read_op->req.rw.offset == 0);
        assert(read_op->req.rw.len == 0x1000);
        assert(read_op->req.rw.meta_revision == 0);
        pretend_op_completed(cli, read_op, 0);
        // No follow-up OSD read: the parent range is fully covered by the writeback cache
        check_op_count(cli, 1, 0);
        assert(done == 1);
    }

    // Case 3: read from the child at a range that overlaps the dirty parent
    // range only at the beginning. has_dirty() still returns true, so the
    // child read is deoptimised. The follow-up parent read (needed for the
    // non-overlapping tail) is issued to the OSD, also with meta_revision == 0.
    {
        cluster_op_t *op = new cluster_op_t();
        op->opcode = OSD_OP_READ;
        op->inode = child_inode;
        op->offset = 0;
        op->len = 0x2000;
        op->iov.push_back(malloc_or_die(op->len), op->len);
        int done = 0;
        op->callback = [&done](cluster_op_t *op)
        {
            assert(op->retval == (int)op->len);
            free(op->iov.buf[0].iov_base);
            delete op;
            done = 1;
        };
        cli->execute(op);
        check_op_count(cli, 1, 1);
        auto cl = cli->msgr->osd_peers.at(1);
        osd_op_t *child_read = cl->sent_ops.begin()->second;
        assert(child_read->req.hdr.opcode == OSD_OP_READ);
        assert(child_read->req.rw.inode == child_inode);
        assert(child_read->req.rw.meta_revision == 0);
        pretend_op_completed(cli, child_read, 0);
        // Parent read for the non-overlapping tail must be issued, also deoptimised
        check_op_count(cli, 1, 1);
        osd_op_t *parent_read = cl->sent_ops.begin()->second;
        assert(parent_read->req.hdr.opcode == OSD_OP_READ);
        assert(parent_read->req.rw.inode == parent_inode);
        assert(parent_read->req.rw.meta_revision == 0);
        pretend_op_completed(cli, parent_read, 0);
        assert(done == 1);
    }
    check_op_count(cli, 1, 0);

    delete cli;
    delete tfd;
    printf("[ok] deoptimize snapshot read test\n");
}

void test_msgr_encrypt()
{
    const size_t sz = 1048576;
    uint8_t *src = (uint8_t*)malloc_or_die(sz);
    for (size_t i = 0; i < sz; i++)
        src[i] = (i*0x1001) % 256;
    uint8_t *crypt = (uint8_t*)malloc_or_die(sz);
    uint8_t *decrypt = (uint8_t*)malloc_or_die(sz);
    uint8_t *crypt2 = (uint8_t*)malloc_or_die(sz);
    uint8_t *key = (uint8_t*)malloc_or_die(64);
    RAND_bytes(key, 64);
    osd_client_t cl;

    // Basic encrypt+decrypt and also get reference data

    auto enc = new op_aes_xts_encrypt_t();
    enc->start(&cl, key, 4096 * 113, 4096);
    size_t in_pos = 0;
    size_t out_pos = 0;
    while (out_pos < sz)
    {
        enc->update(src+in_pos, sz-in_pos, crypt+out_pos, sz-out_pos, in_pos, out_pos);
    }

    auto dec = new op_aes_xts_decrypt_t();
    dec->start(&cl, &key, 1, NULL, 4096 * 113, 4096);
    in_pos = out_pos = 0;
    while (out_pos < sz)
    {
        dec->update(crypt+in_pos, sz-in_pos, decrypt+out_pos, sz-out_pos, in_pos, out_pos);
    }

    assert(memcmp(src, decrypt, sz) == 0);

    // Insufficient output encrypt
    printf("...insufficient output encrypt\n");
    enc->start(&cl, key, 4096 * 114, 4096);
    in_pos = out_pos = 0;
    enc->update(src+4096, 4096, crypt2, 4095, in_pos, out_pos);
    assert(in_pos == 4095);
    assert(out_pos == 4095);
    enc->update(src+4096+in_pos, 4096-in_pos, crypt2+out_pos, 4096-out_pos, in_pos, out_pos);
    assert(in_pos == 4096);
    assert(out_pos == 4096);
    assert(memcmp(crypt2, crypt+4096, 4096) == 0);

    // Fragmented encrypt
    printf("...fragmented encrypt\n");
    enc->start(&cl, key, 4096 * 114, 4096);
    in_pos = out_pos = 0;
    enc->update(src+4096, 2000, crypt2, 4095, in_pos, out_pos);
    assert(in_pos == 2000);
    assert(out_pos == 0);
    enc->update(src+4096+in_pos, 4096-in_pos, crypt2+out_pos, 4096-out_pos, in_pos, out_pos);
    assert(in_pos == 4096);
    assert(out_pos == 4096);
    assert(memcmp(crypt2, crypt+4096, 4096) == 0);

    // Fragmented decrypt
    // Input: 1000 + 2000 + 3000 + 2192, output: 500 + 3000 + 1000 + 3000 + 692
    printf("...fragmented decrypt\n");
    dec->start(&cl, &key, 1, NULL, 4096 * 114, 4096);
    in_pos = out_pos = 0;
    dec->update(crypt+4096, 1000, decrypt, 500, in_pos, out_pos);
    assert(in_pos == 1000);
    assert(out_pos == 0);
    dec->update(crypt+4096+1000, 2000, decrypt, 500, in_pos, out_pos);
    assert(in_pos == 3000);
    assert(out_pos == 0);
    dec->update(crypt+4096+3000, 3000, decrypt, 500, in_pos, out_pos);
    assert(in_pos == 4095);
    assert(out_pos == 500);
    dec->update(crypt+4096+in_pos, 6000-in_pos, decrypt+out_pos, 3000, in_pos, out_pos);
    assert(in_pos == 4095);
    assert(out_pos == 3500);
    dec->update(crypt+4096+in_pos, 6000-in_pos, decrypt+out_pos, 1000, in_pos, out_pos);
    assert(in_pos == 4096);
    assert(out_pos == 4096);
    dec->update(crypt+4096+in_pos, 6000-in_pos, decrypt+out_pos, 4500-out_pos, in_pos, out_pos);
    assert(in_pos == 6000);
    assert(out_pos == 4096);
    dec->update(crypt+4096+in_pos, 8192-in_pos, decrypt+out_pos, 4500-out_pos, in_pos, out_pos);
    assert(in_pos == 8191);
    assert(out_pos == 4500);
    dec->update(crypt+4096+in_pos, 8192-in_pos, decrypt+out_pos, 7500-out_pos, in_pos, out_pos);
    assert(in_pos == 8191);
    assert(out_pos == 7500);
    dec->update(crypt+4096+in_pos, 8192-in_pos, decrypt+out_pos, 8192-out_pos, in_pos, out_pos);
    assert(in_pos == 8192);
    assert(out_pos == 8192);
    assert(memcmp(decrypt, src+4096, 8192) == 0);

    // Extra size decrypt
    // Input: 8192, output: 4096
    printf("...extra size decrypt\n");
    dec->start(&cl, &key, 1, NULL, 4096 * 114, 4096);
    in_pos = out_pos = 0;
    dec->update(crypt+4096, 8192, decrypt, 4096, in_pos, out_pos);
    assert(in_pos == 4096);
    assert(out_pos == 4096);
    assert(memcmp(decrypt, src+4096, 4096) == 0);

    delete dec;
    delete enc;

    free(key);
    free(crypt2);
    free(decrypt);
    free(crypt);
    free(src);
    printf("[ok] msgr aes-xts encryption test\n");
}

void test_msgr_decrypt_chain()
{
    const size_t sz = 4096 * 4;
    uint8_t *src = (uint8_t*)malloc_or_die(sz);
    for (size_t i = 0; i < sz; i++)
        src[i] = (i*0x1001) % 256;
    uint8_t *crypt = (uint8_t*)malloc_or_die(sz);
    uint8_t *decrypt = (uint8_t*)malloc_or_die(sz);
    uint8_t *key = (uint8_t*)malloc_or_die(64);
    RAND_bytes(key, 64);
    uint8_t *key2 = (uint8_t*)malloc_or_die(64);
    RAND_bytes(key2, 64);
    osd_client_t cl;

    // Chained decryption with multiple keys

    // encrypt:
    size_t in_pos = 0, out_pos = 0;
    auto enc = new op_aes_xts_encrypt_t();
    // block 1 with key1
    enc->start(&cl, key, 4096 * 113, 4096);
    enc->update(src, 4096, crypt, 4096, in_pos, out_pos);
    assert(in_pos == 4096 && out_pos == 4096);
    // block 2 as plain
    memcpy(crypt + 4096, src + 4096, 4096);
    // block 3 with key2
    enc->start(&cl, key2, 4096 * 115, 4096);
    enc->update(src + 2*4096, 4096, crypt + 2*4096, 4096, in_pos, out_pos);
    assert(in_pos == 2*4096 && out_pos == 2*4096);
    // block 4 again with key1
    enc->start(&cl, key, 4096 * 116, 4096);
    enc->update(src + 3*4096, 4096, crypt + 3*4096, 4096, in_pos, out_pos);
    assert(in_pos == 3*4096 && out_pos == 3*4096);

    // decrypt:
    uint8_t* keys[3] = { key, key2, NULL };
    uint8_t chain_info[4] = { 0, 2, 1, 0 };
    auto dec = new op_aes_xts_decrypt_t();
    dec->start(&cl, keys, 3, chain_info, 4096 * 113, 4096);
    in_pos = out_pos = 0;
    while (out_pos < sz)
    {
        dec->update(crypt+in_pos, sz-in_pos, decrypt+out_pos, sz-out_pos, in_pos, out_pos);
    }

    assert(memcmp(src, decrypt, sz) == 0);

    delete dec;
    delete enc;

    free(key2);
    free(key);
    free(decrypt);
    free(crypt);
    free(src);
    printf("[ok] msgr aes-xts chained decrypt\n");
}

void cluster_client_test_t::test_vault()
{
    json11::Json::object config;
    config["vault_url"] = "http://vault";
    timerfd_manager_t *tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, config, std::unique_ptr<etcd_state_client_t>(mock));

    mock->set("/vitastor/config/inode/1/1", json11::Json::object {
        { "name", "testimg" },
        { "size", (uint64_t)10*1024*1024*1024 },
        { "enc_key", "vault:key1" },
    });
    mock->set("/vitastor/config/inode/1/2", json11::Json::object {
        { "name", "testimg2" },
        { "size", (uint64_t)10*1024*1024*1024 },
    });
    configure_single_pg_pool(mock);
    mock->resume();
    pretend_connected(cli, 1);

    // No key -> fetch successfully -> complete op

    int *r1 = test_write(cli, 0, 4096, 0x55);
    check_op_count(cli, 1, 0);

    assert(cli->vault_key_load_queue == std::vector<std::string>{"vault:key1"});
    cli->vault_key_load_queue.clear();

    cli->vault_parse_secret("vault:key1", "", json11::Json::object{
        {"data", json11::Json::object {
            {"key", "FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF"}
        }}
    });

    can_complete(r1);
    check_op_count(cli, 1, 1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0, 4096), 0);
    check_completed(r1);

    // No key -> error -> EPERM

    cli->vault_keys.clear();
    cli->inode_cache.clear();
    cli->inode_cache_children.clear();

    r1 = test_write(cli, 0, 4096, 0x55);
    check_op_count(cli, 1, 0);

    assert(cli->vault_key_load_queue == std::vector<std::string>{"vault:key1"});
    cli->vault_key_load_queue.clear();

    timespec now = {};
    clock_gettime(CLOCK_REALTIME, &now);
    cli->vault_token = "stale-token";
    cli->vault_token_expire.tv_sec = now.tv_sec + 3600;
    can_complete(r1);
    cli->vault_parse_secret("vault:key1", "HTTP 403 Forbidden", json11::Json(), 403);
    check_op_count(cli, 1, 0);
    assert(*r1 == -EPERM);
    delete r1;
    assert(cli->vault_token.empty());
    assert(cli->vault_token_expire.tv_sec == 0);

    // Retry after error

    assert(cli->vault_keys.at("vault:key1").key_state == VAULT_KEY_ERROR);
    cli->vault_keys.at("vault:key1").load_time.tv_sec -= cli->vault_error_timeout_sec+1;
    cli->inode_cache.at(0x1000000000001)->err_timeout.tv_sec -= cli->vault_error_timeout_sec+1;

    r1 = test_write(cli, 0, 4096, 0x55);
    check_op_count(cli, 1, 0);

    assert(cli->vault_key_load_queue == std::vector<std::string>{"vault:key1"});
    cli->vault_key_load_queue.clear();

    cli->vault_parse_secret("vault:key1", "", json11::Json::object{
        {"data", json11::Json::object {
            {"key", "FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF"}
        }}
    });

    can_complete(r1);
    check_op_count(cli, 1, 1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0, 4096), 0);
    check_completed(r1);

    // SYNC/FLUSH must not overtake a WRITE parked while waiting for its Vault key

    cli->vault_keys.clear();
    cli->inode_cache.clear();
    cli->inode_cache_children.clear();
    cli->key_wait_ops.clear();

    r1 = test_write(cli, 0, 4096, 0x55);
    check_op_count(cli, 1, 0);
    assert(cli->vault_key_load_queue == std::vector<std::string>{"vault:key1"});
    cli->vault_key_load_queue.clear();

    int *r2 = test_sync(cli);
    // SYNC is parked in key_wait_ops behind the write and must not complete yet
    assert(*r2 == -1000);
    check_op_count(cli, 1, 0);
    assert(cli->key_wait_ops.size() == 2);

    cli->vault_parse_secret("vault:key1", "", json11::Json::object{
        {"data", json11::Json::object {
            {"key", "FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF"}
        }}
    });

    // The write is sent first; SYNC waits for it
    can_complete(r1);
    can_complete(r2);
    check_op_count(cli, 1, 1);
    osd_op_t *write_op = find_op(cli, 1, OSD_OP_WRITE, 0, 4096);
    assert(write_op != NULL);
    assert(find_op(cli, 1, OSD_OP_SYNC, 0, 0) == NULL);
    assert(*r2 == -1001);
    pretend_op_completed(cli, write_op, 0);
    check_completed(r1);

    // Only now SYNC is sent to the OSD and may complete
    osd_op_t *sync_op = find_op(cli, 1, OSD_OP_SYNC, 0, 0);
    assert(sync_op != NULL);
    assert(*r2 == -1001);
    pretend_op_completed(cli, sync_op, 0);
    check_completed(r2);

    // Dirty-limit SYNCs parked behind a Vault key-waiting op must still reset
    // the dirty budget, otherwise every later write creates another parked SYNC
    cli->vault_keys.clear();
    cli->inode_cache.clear();
    cli->inode_cache_children.clear();
    cli->key_wait_ops.clear();
    cli->dirty_bytes = 0;
    cli->dirty_ops = 0;
    cli->client_max_dirty_bytes = 1024*1024*1024;
    cli->client_max_dirty_ops = 2;
    int *rkey = test_write(cli, 0, 4096, 0x55);
    assert(cli->key_wait_ops.size() == 1);
    cli->vault_key_load_queue.clear();
    std::vector<int*> rwrites;
    for (int i = 0; i < 6; i++)
    {
        int *rw = test_write(cli, 4096*(i+1), 4096, 0x66, NULL, false, 0x1000000000002);
        can_complete(rw);
        rwrites.push_back(rw);
    }
    int parked_syncs = 0;
    for (auto op: cli->key_wait_ops)
        if (op->opcode == OSD_OP_SYNC)
            parked_syncs++;
    assert(parked_syncs == 2);
    can_complete(rkey);
    cli->vault_parse_secret("vault:key1", "", json11::Json::object{
        {"data", json11::Json::object {
            {"key", "FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF"}
        }}
    });
    while (cli->msgr->osd_peers.at(1)->sent_ops.size())
    {
        osd_op_t *op = cli->msgr->osd_peers.at(1)->sent_ops.begin()->second;
        pretend_op_completed(cli, op, 0);
    }
    assert(cli->key_wait_ops.empty());
    assert(cli->op_queue_head == NULL);
    for (auto rw: rwrites)
        delete rw;
    delete rkey;

    // Free client
    delete cli;
    delete tfd;
    printf("[ok] basic vault key fetch test\n");
}

void cluster_client_test_t::test_vault_no_url()
{
    json11::Json::object config;
    timerfd_manager_t *tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, config, std::unique_ptr<etcd_state_client_t>(mock));

    mock->set("/vitastor/config/inode/1/1", json11::Json::object {
        { "name", "testimg" },
        { "size", (uint64_t)10*1024*1024*1024 },
        { "enc_key", "vault:key1" },
    });
    configure_single_pg_pool(mock);
    mock->resume();

    timespec now;
    clock_gettime(CLOCK_REALTIME, &now);
    auto icache1 = cli->inode_cache_get(0x1000000000001);
    assert(icache1 && icache1->err_code == EPERM);
    // Missing vault_url must still cache the error until vault_error_timeout_sec expires
    assert(icache1->err_timeout.tv_sec > now.tv_sec);

    std::shared_ptr<inode_cache_t> icache2 = cli->inode_cache_get(0x1000000000001);
    assert(icache2 == icache1);

    // Rebuilding an expired cached error must not print the raw timestamp either
    icache1->err_timeout.tv_sec -= cli->vault_error_timeout_sec+1;
    clock_gettime(CLOCK_REALTIME, &now);
    std::shared_ptr<inode_cache_t> icache3 = cli->inode_cache_get(0x1000000000001);
    assert(icache3 && icache3 != icache1 && icache3->err_code == EPERM);
    assert(icache3->err_timeout.tv_sec > now.tv_sec);

    delete cli;
    delete tfd;
    printf("[ok] vault missing vault_url error cache test\n");
}

void test_pg_config_disappears()
{
    json11::Json config;
    timerfd_manager_t *tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, config, std::unique_ptr<etcd_state_client_t>(mock));

    configure_single_pg_pool(mock);
    mock->resume();
    int *r1 = test_write(cli, 0, 4096, 0x55);

    // A bad guy removes /pg/config. Client shouldn't crash but should return EINVAL.
    can_complete(r1);
    mock->set("/vitastor/pg/config", json11::Json::object {
        { "items", json11::Json::object { } }
    });
    assert(*r1 == -EINVAL);
    delete r1;

    delete cli;
    delete tfd;
    printf("[ok] test_pg_config_disappears\n");
}

void test_sync_released_during_continue_ops()
{
    json11::Json config;
    timerfd_manager_t *tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, config, std::unique_ptr<etcd_state_client_t>(mock));

    configure_single_pg_pool(mock);
    mock->resume();
    // The OSD isn't connected: the write waits, and the SYNC waits for the write
    int *r1 = test_write(cli, 0, 4096, 0x55);
    int *r2 = test_sync(cli);

    // The write fails in continue_ops(), and the SYNC it releases completes and is freed at once:
    // continue_ops() must not go on from the write to the SYNC
    can_complete(r1);
    can_complete(r2);
    mock->set("/vitastor/pg/config", json11::Json::object {
        { "items", json11::Json::object { } }
    });
    assert(*r1 == -EINVAL);
    check_completed(r2);
    delete r1;

    delete cli;
    delete tfd;
    printf("[ok] test_sync_released_during_continue_ops\n");
}

void test_snapshot_over_nonexistent_pool()
{
    json11::Json config;
    timerfd_manager_t *tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, config, std::unique_ptr<etcd_state_client_t>(mock));

    configure_single_pg_pool(mock);
    mock->set("/vitastor/config/inode/1/1", json11::Json::object {
        { "name", "parent" },
        { "parent_id", 1 },
        { "parent_pool", 2 },
    });
    mock->resume();
    pretend_connected(cli, 1);
    int *r1 = test_read(cli, 0, 4096);
    check_op_count(cli, 1, 1);
    can_complete(r1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_READ, 0, 4096), 0);
    assert(*r1 == -EINVAL);
    delete r1;

    delete cli;
    delete tfd;
    printf("[ok] test_snapshot_over_nonexistent_pool\n");
}

static void sleep_until(const timespec & start, long ms)
{
    timespec t = { .tv_sec = start.tv_sec + ms/1000, .tv_nsec = start.tv_nsec + (ms%1000)*1000000 };
    if (t.tv_nsec >= 1000000000)
    {
        t.tv_sec++;
        t.tv_nsec -= 1000000000;
    }
    while (clock_nanosleep(CLOCK_REALTIME, TIMER_ABSTIME, &t, NULL) == EINTR) {}
}

// Listing deadlines are in real time, so the test sleeps. PG 3 is first seen inactive after
// the listing of PG 2, so its deadline is later than PG 1's. When the timer fired for PG 1,
// PG 3 was left without a timer and its listing waited for an unrelated etcd event
void test_list_wait_active_timeout()
{
    timerfd_manager_t *tfd = new timerfd_manager_t(nullptr);
    tfd->set_fd_handler = [](int, bool, std::function<void(int, int)>) {};
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, json11::Json::object {
        { "client_wait_up_timeout", 1 },
    }, std::unique_ptr<etcd_state_client_t>(mock));
    mock->set("/vitastor/config/pools", json11::Json::object {
        { "1", json11::Json::object {
            { "name", "hddpool" },
            { "scheme", "replicated" },
            { "pg_size", 2 },
            { "pg_minsize", 1 },
            { "pg_count", 3 },
            { "failure_domain", "osd" },
            { "immediate_commit", "all" },
        } }
    });
    json11::Json::object pgs;
    for (int i = 1; i <= 3; i++)
    {
        pgs[std::to_string(i)] = json11::Json::object {
            { "osd_set", json11::Json::array { 1, 2 } },
            { "primary", 1 },
        };
    }
    mock->set("/vitastor/pg/config", json11::Json::object {
        { "items", json11::Json::object { { "1", pgs } } }
    });
    // Only PG 2 is active
    mock->set("/vitastor/pg/state/1/2", json11::Json::object {
        { "peers", json11::Json::array { 1, 2 } },
        { "primary", 1 },
        { "state", json11::Json::array { "active" } },
    });
    mock->resume();
    pretend_connected(cli, 1);

    std::map<pg_num_t, int> listed;
    timespec start;
    clock_gettime(CLOCK_REALTIME, &start);
    cli->list_inode(INODE_WITH_POOL(1, 1), 0, 0, 1, [&](int status, int pgs_left, pg_num_t pg_num, std::set<object_id>&& objects)
    {
        printf("PG %u listed: status %d, %d PGs left\n", pg_num, status, pgs_left);
        listed[pg_num] = status;
    });
    osd_op_t *list_op = NULL;
    for (auto & op_p: cli->msgr->osd_peers.at(1)->sent_ops)
    {
        if (op_p.second->req.hdr.opcode == OSD_OP_SEC_LIST)
            list_op = op_p.second;
    }
    assert(list_op && list_op->req.sec_list.list_pg == 2);

    // PG 2 replies after 0.5 s, then PG 3 is seen inactive
    sleep_until(start, 500);
    cli->msgr->clients[list_op->client_id]->sent_ops.erase(list_op->req.hdr.id);
    list_op->reply.hdr.magic = SECONDARY_OSD_REPLY_MAGIC;
    list_op->reply.hdr.id = list_op->req.hdr.id;
    list_op->reply.hdr.opcode = OSD_OP_SEC_LIST;
    list_op->reply.hdr.retval = 0;
    list_op->reply.sec_list.flags = OSD_LIST_PRIMARY;
    std::function<void(osd_op_t*)>(list_op->callback)(list_op);
    assert(listed.size() == 1 && listed.at(2) == 0);

    // PG 1 times out
    sleep_until(start, 1200);
    tfd->tick((timespec){ .tv_sec = 1, .tv_nsec = 200000000 });
    assert(listed.size() == 2 && listed.at(1) == -EPIPE);

    // PG 3 times out too
    sleep_until(start, 2000);
    tfd->tick((timespec){ .tv_sec = 0, .tv_nsec = 800000000 });
    assert(listed.size() == 3 && listed.at(3) == -EPIPE);

    delete cli;
    delete tfd;
    printf("[ok] test_list_wait_active_timeout\n");
}

// A pool without PGs (not placed yet, or its PG configuration is invalid) has nothing to list.
// The listing ended without calling back, and rm-data waited for it forever
void test_list_pool_without_pgs()
{
    timerfd_manager_t *tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, json11::Json::object{}, std::unique_ptr<etcd_state_client_t>(mock));
    mock->set("/vitastor/config/pools", json11::Json::object {
        { "1", json11::Json::object {
            { "name", "hddpool" },
            { "scheme", "replicated" },
            { "pg_size", 2 },
            { "pg_minsize", 1 },
            { "pg_count", 3 },
            { "failure_domain", "osd" },
            { "immediate_commit", "all" },
        } }
    });
    mock->resume();
    int calls = 0, last_status = 0, last_left = -1;
    cli->list_inode(INODE_WITH_POOL(1, 1), 0, 0, 1, [&](int status, int pgs_left, pg_num_t pg_num, std::set<object_id>&& objects)
    {
        calls++;
        last_status = status;
        last_left = pgs_left;
    });
    assert(calls == 1 && last_status == -EINVAL && last_left == 0);

    delete cli;
    delete tfd;
    printf("[ok] test_list_pool_without_pgs\n");
}

// In fallback mode, the current primary can be missing from target_set/history
// (for example after /pg/config is updated while /pg/state still names the old
// primary). The listing still has to contact it instead of sending no SEC_LIST
// and staying in LIST_PG_SENT forever.
void test_list_fallback_empty_peers()
{
    timerfd_manager_t *tfd = new timerfd_manager_t(nullptr);
    tfd->set_fd_handler = [](int, bool, std::function<void(int, int)>) {};
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, json11::Json::object {
        { "client_retry_interval", 10 },
    }, std::unique_ptr<etcd_state_client_t>(mock));
    mock->set("/vitastor/config/pools", json11::Json::object {
        { "1", json11::Json::object {
            { "name", "hddpool" },
            { "scheme", "replicated" },
            { "pg_size", 2 },
            { "pg_minsize", 1 },
            { "pg_count", 1 },
            { "failure_domain", "osd" },
            { "immediate_commit", "all" },
        } }
    });
    mock->set("/vitastor/pg/config", json11::Json::object {
        { "items", json11::Json::object {
            { "1", json11::Json::object {
                { "1", json11::Json::object {
                    { "osd_set", json11::Json::array { 2, 3 } },
                    { "primary", 1 },
                } }
            } }
        } }
    });
    mock->set("/vitastor/pg/state/1/1", json11::Json::object {
        { "primary", 1 },
        { "state", json11::Json::array { "active", "degraded" } },
    });
    mock->resume();
    pretend_connected(cli, 1);

    int calls = 0, status = -1, pgs_left = -1;
    cli->list_inode(INODE_WITH_POOL(1, 1), 0, 0, 1, [&](int st, int left, pg_num_t, std::set<object_id>&&)
    {
        calls++;
        status = st;
        pgs_left = left;
    });
    osd_op_t *list_op = NULL;
    for (auto & op_p: cli->msgr->osd_peers.at(1)->sent_ops)
        if (op_p.second->req.hdr.opcode == OSD_OP_SEC_LIST)
            list_op = op_p.second;
    assert(list_op);
    cli->msgr->clients[list_op->client_id]->sent_ops.erase(list_op->req.hdr.id);
    list_op->reply.hdr.magic = SECONDARY_OSD_REPLY_MAGIC;
    list_op->reply.hdr.id = list_op->req.hdr.id;
    list_op->reply.hdr.opcode = OSD_OP_SEC_LIST;
    list_op->reply.hdr.retval = 0;
    list_op->reply.sec_list.flags = 0;
    list_op->reply.sec_list.stable_count = 0;
    std::function<void(osd_op_t*)>(list_op->callback)(list_op);

    // Old primary didn't set OSD_LIST_PRIMARY: the retry must still list the
    // primary even though it is absent from target_set and other peers are down.
    timespec start;
    clock_gettime(CLOCK_REALTIME, &start);
    sleep_until(start, 30);
    tfd->tick((timespec){ .tv_sec = 0, .tv_nsec = 10000000 });
    list_op = NULL;
    for (auto & op_p: cli->msgr->osd_peers.at(1)->sent_ops)
        if (op_p.second->req.hdr.opcode == OSD_OP_SEC_LIST)
            list_op = op_p.second;
    assert(list_op && list_op->req.sec_list.list_pg == 1);
    cli->msgr->clients[list_op->client_id]->sent_ops.erase(list_op->req.hdr.id);
    list_op->reply.hdr.magic = SECONDARY_OSD_REPLY_MAGIC;
    list_op->reply.hdr.id = list_op->req.hdr.id;
    list_op->reply.hdr.opcode = OSD_OP_SEC_LIST;
    list_op->reply.hdr.retval = 0;
    list_op->reply.sec_list.flags = 0;
    list_op->reply.sec_list.stable_count = 0;
    std::function<void(osd_op_t*)>(list_op->callback)(list_op);
    assert(calls == 1 && status == 0 && pgs_left == 0);

    delete cli;
    delete tfd;
    printf("[ok] test_list_fallback_empty_peers\n");
}

// Data loss reproduction: dirty buffer re-flush after PG primary change.
//
// A write buffer is acknowledged by OSD 2 while OSD 2 is the PG primary.
// Then the primary moves back to OSD 1 and OSD 2 goes down.  The only copy
// of the data acknowledged by the client was on OSD 2, so the client must
// re-flush the buffer to the current primary (OSD 1) before SYNC is allowed
// to report success.
//
// Before the fix the repeat logic used affects_osd() which compares the
// crashed OSD against the *current* pg_config.cur_primary.  Since the primary
// has already moved back to OSD 1, affects_osd(2) returns false, the buffer
// is never re-flushed, and SYNC completes with 0 without ever writing the
// data to a live OSD - silent data loss.
void test_primary_change_flush_loss()
{
    json11::Json config;
    timerfd_manager_t *tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, config, std::unique_ptr<etcd_state_client_t>(mock));

    // Pool: replicated, OSDs [1, 2], primary OSD 1
    configure_single_pg_pool(mock);
    mock->resume();
    pretend_connected(cli, 1);
    pretend_connected(cli, 2);
    cluster_client_test_t::continue_ops(cli);

    // First PG primary change: 1 -> 2 (before any write, so the change itself
    // must not post anything to any OSD)
    mock->set("/vitastor/pg/state/1/1", json11::Json::object {
        { "peers", json11::Json::array { 1, 2 } },
        { "primary", 2 },
        { "state", json11::Json::array { "active" } },
    });
    cluster_client_test_t::continue_ops(cli);
    check_op_count(cli, 1, 0);
    check_op_count(cli, 2, 0);

    // Post a write while OSD 2 is primary - it becomes a REPEATING flush to OSD 2
    int *r1 = test_write(cli, 0x2000, 0x1000, 0x56);
    can_complete(r1);
    cluster_client_test_t::continue_ops(cli);
    osd_op_t *flush_op = find_op(cli, 2, OSD_OP_WRITE, 0x2000, 0x1000);
    assert(flush_op != NULL);

    // Second PG primary change: 2 -> 1.
    // The buffer is still REPEATING (in-flight), so repeat logic skips it -
    // nothing is re-queued and the in-flight op stays pointed at OSD 2
    mock->set("/vitastor/pg/state/1/1", json11::Json::object {
        { "peers", json11::Json::array { 1, 2 } },
        { "primary", 1 },
        { "state", json11::Json::array { "active" } },
    });
    cluster_client_test_t::continue_ops(cli);
    check_op_count(cli, 1, 0);
    check_op_count(cli, 2, 1);

    // OSD 2 acknowledges the flush.  Now the only copy of the acknowledged
    // data exists on OSD 2, which is no longer the primary
    pretend_op_completed(cli, flush_op, 0);
    check_completed(r1);

    // OSD 2 crashes and restarts.  repeer_pgs(2) fires the repeat logic
    pretend_disconnected(cli, 2);
    pretend_connected(cli, 2);
    cluster_client_test_t::continue_ops(cli);

    // Data safety invariant: the data whose last successful write went to
    // the now-dead OSD 2 must be re-flushed to the current primary OSD 1.
    // The pre-fix affects_osd(2) check sees cur_primary == 1 and skips it.
    osd_op_t *reflush_op = find_op(cli, 1, OSD_OP_WRITE, 0x2000, 0x1000);
    if (reflush_op == NULL)
    {
        printf("error: the buffer acknowledged by crashed OSD 2 was not re-flushed to the new primary OSD 1;\n"
            "SYNC would complete with no live OSD holding the data\n");
    }
    assert(reflush_op != NULL);
    pretend_op_completed(cli, reflush_op, 0);

    // Only now SYNC may legitimately complete
    int *r2 = test_sync(cli);
    can_complete(r2);
    cluster_client_test_t::continue_ops(cli);
    osd_op_t *sync_op1 = find_op(cli, 1, OSD_OP_SYNC, 0, 0);
    assert(sync_op1 != NULL);
    osd_op_t *sync_op2 = find_op(cli, 2, OSD_OP_SYNC, 0, 0);
    assert(sync_op2 != NULL);
    pretend_op_completed(cli, sync_op1, 0);
    pretend_op_completed(cli, sync_op2, 0);
    check_completed(r2);

    delete cli;
    delete tfd;
    printf("[ok] primary change flush loss test\n");
}

// Data loss reproduction: SYNC failure must keep dirty state.
//
// SYNC is posted to the dirty OSD, then fails with -EIO.  The client must
// re-post the SYNC and only then complete the user operation.  Before the fix
// dirty_osds was cleared when posting the SYNC and never restored on failure,
// so the retry concluded "sync is not required", completed the user SYNC with
// 0 without any OSD ever being synced, and every subsequent SYNC became a
// silent no-op too.
void test_sync_fail_dirty_state_loss()
{
    // Retry immediately on -EIO
    json11::Json config = json11::Json::object {
        { "client_eio_retry_interval", 0 },
    };
    timerfd_manager_t *tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, config, std::unique_ptr<etcd_state_client_t>(mock));

    configure_single_pg_pool(mock);
    mock->resume();
    pretend_connected(cli, 1);
    cluster_client_test_t::continue_ops(cli);

    // Write + complete on OSD 1 -> buffer is CACHE_WRITTEN, dirty_osds = {1}
    int *r1 = test_write(cli, 0x1000, 0x1000, 0x55);
    can_complete(r1);
    cluster_client_test_t::continue_ops(cli);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0x1000, 0x1000), 0);
    check_completed(r1);

    // Post SYNC; it goes to OSD 1 and fails with -EIO
    int *r2 = test_sync(cli);
    can_complete(r2);
    cluster_client_test_t::continue_ops(cli);
    osd_op_t *sync_op = find_op(cli, 1, OSD_OP_SYNC, 0, 0);
    assert(sync_op != NULL);
    pretend_op_completed(cli, sync_op, -EIO);
    cluster_client_test_t::continue_ops(cli);

    // Data safety invariant: the failed SYNC must be re-posted to OSD 1 and
    // the user SYNC must not complete until a real SYNC succeeds
    if (*r2 != -1001)
    {
        printf("error: SYNC completed successfully even though OSD 1 never acknowledged a sync\n");
    }
    assert(*r2 == -1001);
    osd_op_t *sync_op2 = find_op(cli, 1, OSD_OP_SYNC, 0, 0);
    if (sync_op2 == NULL)
    {
        printf("error: failed SYNC was not re-posted to OSD 1 (dirty_osds was lost)\n");
    }
    assert(sync_op2 != NULL);
    pretend_op_completed(cli, sync_op2, 0);
    check_completed(r2);

    delete cli;
    delete tfd;
    printf("[ok] sync fail dirty state loss test\n");
}


// CAS write/delete over two objects must fail with -EINVAL before anything is
// sent: the OSD checks the version of one object only
// The deadline of an operation with OSD_OP_WAIT_UP_TIMEOUT is in real time, so the test sleeps.
// An operation that first found its PG inactive had no timer to see the deadline expire,
// and waited for an unrelated event instead of failing after client_wait_up_timeout.
// The second delete starts waiting 0.5 s later, so it needs the timer again after it
// fires for the first one
void test_wait_up_timeout_inactive_pg()
{
    timerfd_manager_t *tfd = new timerfd_manager_t(nullptr);
    tfd->set_fd_handler = [](int, bool, std::function<void(int, int)>) {};
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, json11::Json::object {
        { "client_wait_up_timeout", 1 },
    }, std::unique_ptr<etcd_state_client_t>(mock));
    configure_single_pg_pool(mock, "all");
    mock->set("/vitastor/pg/state/1/1", json11::Json::object {
        { "peers", json11::Json::array { 1 } },
        { "primary", 1 },
        { "state", json11::Json::array { "incomplete" } },
    });
    mock->resume();

    int r[2] = { 1, 1 };
    timespec start;
    clock_gettime(CLOCK_REALTIME, &start);
    for (int i = 0; i < 2; i++)
    {
        if (i > 0)
            usleep(500000);
        cluster_op_t *op = new cluster_op_t;
        op->opcode = OSD_OP_DELETE;
        op->inode = 0x1000000000001;
        op->offset = i*0x20000;
        op->len = 0;
        op->flags = OSD_OP_WAIT_UP_TIMEOUT;
        op->callback = [&r, i](cluster_op_t *op)
        {
            r[i] = op->retval;
            delete op;
        };
        cli->execute(op);
    }

    // Only the retry timer moves the deletes on from here. It follows the real time
    // that passed, so a stall of the test can't fail it
    timespec prev = start;
    for (int i = 0; i < 50 && (r[0] == 1 || r[1] == 1); i++)
    {
        usleep(100000);
        timespec now;
        clock_gettime(CLOCK_REALTIME, &now);
        long ns = (now.tv_sec - prev.tv_sec)*1000000000l + now.tv_nsec - prev.tv_nsec;
        tfd->tick((timespec){ .tv_sec = ns / 1000000000, .tv_nsec = ns % 1000000000 });
        prev = now;
    }
    assert(r[0] == -ETIMEDOUT && r[1] == -ETIMEDOUT);

    delete cli;
    delete tfd;
    printf("[ok] test_wait_up_timeout_inactive_pg\n");
}

void test_cas_cross_object()
{
    json11::Json config;
    timerfd_manager_t *tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, config, std::unique_ptr<etcd_state_client_t>(mock));
    configure_single_pg_pool(mock, "all");
    mock->resume();
    pretend_connected(cli, 1);
    cluster_client_test_t::continue_ops(cli);

    const uint64_t obj_size = 128*1024; // default block_size
    struct { uint64_t opcode, offset, len; int64_t expected; } cases[] = {
        { OSD_OP_WRITE, obj_size-0x1000, 0x2000, -EINVAL },
        { OSD_OP_DELETE, obj_size-0x1000, 0x2000, -EINVAL },
        // ends exactly at the object boundary: one part, must be sent whole
        { OSD_OP_WRITE, obj_size-0x2000, 0x2000, 0x2000 },
    };
    int fails = 0;
    for (auto & c: cases)
    {
        const char *name = c.opcode == OSD_OP_WRITE ? "write" : "delete";
        int64_t r = -1000;
        cluster_op_t *op = new cluster_op_t();
        op->opcode = c.opcode;
        op->inode = 0x1000000000001;
        op->offset = c.offset;
        op->len = c.len;
        op->version = 2;
        if (c.opcode == OSD_OP_WRITE)
        {
            op->iov.push_back(malloc_or_die(c.len), c.len);
            memset(op->iov.buf[0].iov_base, 0x5a, c.len);
        }
        op->callback = [&r](cluster_op_t *op) { r = op->retval; };
        cli->execute(op);
        osd_client_t *cl = cli->msgr->osd_peers.at(1);
        for (auto it = cl->sent_ops.begin(); r == -1000 && it != cl->sent_ops.end(); it = cl->sent_ops.begin())
        {
            osd_op_t *part = it->second;
            printf("CAS %s %jx+%jx: sent %jx+%x to OSD 1\n", name, c.offset, c.len, part->req.rw.offset, part->req.rw.len);
            pretend_op_completed(cli, part, 0);
        }
        printf("CAS %s %jx+%jx version 2: retval %jd, expected %jd\n", name, c.offset, c.len, r, c.expected);
        if (r != c.expected || cl->sent_ops.size())
            fails++;
        if (c.opcode == OSD_OP_WRITE)
            free(op->iov.buf[0].iov_base);
        delete op;
    }
    assert(!fails);

    delete cli;
    delete tfd;
    printf("[ok] CAS over two objects test\n");
}

static void test_on_ready_after_offline_ops()
{
    json11::Json config;
    timerfd_manager_t *tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, config, std::unique_ptr<etcd_state_client_t>(mock));

    int *r1 = test_write(cli, 0, 4096, 0x55);
    int *rsync = NULL;
    bool hook_flush = true;
    bool sync_done_in_hook = false;
    cli->on_ready([&]()
    {
        hook_flush = cli->flush();
        rsync = test_sync(cli);
        sync_done_in_hook = (*rsync == 1);
    });

    configure_single_pg_pool(mock);
    mock->resume();
    assert(rsync != NULL);
    // The offline write must already be queued when ready hooks run
    assert(!hook_flush);
    assert(!sync_done_in_hook);

    pretend_connected(cli, 1);
    check_op_count(cli, 1, 1);
    can_complete(r1);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0, 4096), 0);
    check_completed(r1);
    check_op_count(cli, 1, 1);
    can_complete(rsync);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_SYNC, 0, 0), 0);
    check_completed(rsync);

    delete cli;
    delete tfd;
    printf("[ok] on_ready after offline_ops test\n");
}

// Non-ringloop flush() must send OSD_OP_SYNC even when writeback_queue is empty.
// A non-immediate write without writeback stays in dirty_buffers as CACHE_REPEATING/WRITTEN
// and its primary OSD is recorded in dirty_osds, but it never enters writeback_queue.
void test_nonringloop_flush_sends_sync()
{
    json11::Json config;
    timerfd_manager_t *tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, config, std::unique_ptr<etcd_state_client_t>(mock));

    configure_single_pg_pool(mock, "none");
    mock->resume();
    pretend_connected(cli, 1);
    cluster_client_test_t::continue_ops(cli);

    // Complete a write without immediate commit; no SYNC has happened yet
    int *r1 = test_write(cli, 0x1000, 0x1000, 0x55);
    can_complete(r1);
    cluster_client_test_t::continue_ops(cli);
    pretend_op_completed(cli, find_op(cli, 1, OSD_OP_WRITE, 0x1000, 0x1000), 0);
    check_completed(r1);
    check_op_count(cli, 1, 0);

    // flush() must now send a SYNC to the dirty OSD
    assert(!cli->flush());
    osd_op_t *sync_op = find_op(cli, 1, OSD_OP_SYNC, 0, 0);
    if (sync_op == NULL)
    {
        printf("error: non-ringloop flush() did not send OSD_OP_SYNC despite dirty_osds\n");
    }
    assert(sync_op != NULL);
    pretend_op_completed(cli, sync_op, 0);
    assert(cli->flush());
    check_op_count(cli, 1, 0);

    delete cli;
    delete tfd;
    printf("[ok] non-ringloop flush sends sync test\n");
}

// A cross-pool parent is not in icache->chain, but it must still be recorded
// in inode_cache_children so changes to it invalidate the child's cached
// parent walk (including has_parent_loop)
void cluster_client_test_t::test_crosspool_icache_children()
{
    json11::Json config;
    timerfd_manager_t *tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, config, std::unique_ptr<etcd_state_client_t>(mock));

    auto pool_cfg = [](const std::string &name) {
        return json11::Json::object {
            { "name", name },
            { "scheme", "replicated" },
            { "pg_size", 2 },
            { "pg_minsize", 1 },
            { "pg_count", 1 },
            { "failure_domain", "osd" },
            { "immediate_commit", "none" },
        };
    };
    mock->set("/vitastor/config/pools", json11::Json::object {
        { "1", pool_cfg("pool1") },
        { "2", pool_cfg("pool2") },
        { "3", pool_cfg("pool3") },
    });
    // C=pool1/2 -> P=pool2/1 -> G=pool1/3 -> C
    mock->set("/vitastor/config/inode/1/2", json11::Json::object {
        { "name", "C" }, { "parent_id", 1 }, { "parent_pool", 2 },
    });
    mock->set("/vitastor/config/inode/2/1", json11::Json::object {
        { "name", "P" }, { "parent_id", 3 }, { "parent_pool", 1 },
    });
    mock->set("/vitastor/config/inode/1/3", json11::Json::object {
        { "name", "G" }, { "parent_id", 2 },
    });
    // C2=pool1/4 -> P2=pool2/2 -> Q=pool2/5 -> P2 (loop inside pool2)
    mock->set("/vitastor/config/inode/1/4", json11::Json::object {
        { "name", "C2" }, { "parent_id", 2 }, { "parent_pool", 2 },
    });
    mock->set("/vitastor/config/inode/2/2", json11::Json::object {
        { "name", "P2" }, { "parent_id", 5 },
    });
    mock->set("/vitastor/config/inode/2/5", json11::Json::object {
        { "name", "Q" }, { "parent_id", 2 },
    });
    // C3=pool1/6 -> P3=pool2/3 -> R3=pool3/1
    mock->set("/vitastor/config/inode/1/6", json11::Json::object {
        { "name", "C3" }, { "parent_id", 3 }, { "parent_pool", 2 },
    });
    mock->set("/vitastor/config/inode/2/3", json11::Json::object {
        { "name", "P3" }, { "parent_id", 1 }, { "parent_pool", 3 },
    });
    mock->set("/vitastor/config/inode/3/1", json11::Json::object {
        { "name", "R3" },
    });
    mock->resume();

    inode_t C = INODE_WITH_POOL(1, 2);
    inode_t P = INODE_WITH_POOL(2, 1);
    auto ic = cluster_client_test_t::get_icache(cli, C);
    assert(ic && ic->has_parent_loop && ic->other_pool_parent_id == P);
    assert(cli->inode_cache_children.count(std::make_pair(P, C)) == 1);

    // Breaking the cycle at cross-pool parent P must invalidate C's cache
    mock->set("/vitastor/config/inode/2/1", json11::Json::object {
        { "name", "P" },
    });
    assert(cli->inode_cache.find(C) == cli->inode_cache.end());
    auto ic2 = cluster_client_test_t::get_icache(cli, C);
    assert(ic2 && !ic2->has_parent_loop);

    // Deeper cross-pool ancestors must also invalidate the child
    inode_t C2 = INODE_WITH_POOL(1, 4);
    inode_t Q = INODE_WITH_POOL(2, 5);
    auto ic3 = cluster_client_test_t::get_icache(cli, C2);
    assert(ic3 && ic3->has_parent_loop);
    assert(cli->inode_cache_children.count(std::make_pair(Q, C2)) == 1);
    mock->set("/vitastor/config/inode/2/5", json11::Json::object {
        { "name", "Q" },
    });
    assert(cli->inode_cache.find(C2) == cli->inode_cache.end());
    auto ic4 = cluster_client_test_t::get_icache(cli, C2);
    assert(ic4 && !ic4->has_parent_loop);

    inode_t C3 = INODE_WITH_POOL(1, 6);
    inode_t R3 = INODE_WITH_POOL(3, 1);
    auto ic5 = cluster_client_test_t::get_icache(cli, C3);
    assert(ic5 && !ic5->has_parent_loop && ic5->other_pool_parent_id == INODE_WITH_POOL(2, 3));
    assert(cli->inode_cache_children.count(std::make_pair(R3, C3)) == 1);
    mock->set("/vitastor/config/inode/3/1", json11::Json::object {
        { "name", "R3" }, { "readonly", true },
    });
    assert(cli->inode_cache.find(C3) == cli->inode_cache.end());

    delete cli;
    delete tfd;
    printf("[ok] cross-pool inode cache children invalidation test\n");
}

int main(int narg, char *args[])
{
    test1();
    test2();
    test_writeback();
    test_writeback_merge();
    test_writeback_queue_split();
    test_deoptimize_snapshot_read();
    test_msgr_encrypt();
    test_msgr_decrypt_chain();
    test_primary_change_flush_loss();
    test_sync_fail_dirty_state_loss();
    test_cas_cross_object();
    test_wait_up_timeout_inactive_pg();
    cluster_client_test_t::test_vault();
    cluster_client_test_t::test_vault_no_url();
    test_pg_config_disappears();
    test_sync_released_during_continue_ops();
    test_snapshot_over_nonexistent_pool();
    test_list_wait_active_timeout();
    test_list_pool_without_pgs();
    test_on_ready_after_offline_ops();
    test_list_fallback_empty_peers();
    test_nonringloop_flush_sends_sync();
    cluster_client_test_t::test_crosspool_icache_children();
    return 0;
}
