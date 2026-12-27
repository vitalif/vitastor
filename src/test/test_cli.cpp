// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// Regression test: rm-osd history update retry after a CAS conflict must rebuild
// from the unmutated pool_config cache, wait retry_wait and send the updated
// history transaction instead of silently reporting success.

#undef NDEBUG
#include <assert.h>
#include <stdio.h>
#include <memory>
#include <algorithm>

#include "cli.h"
#include "cluster_client.h"
#include "etcd_state_client_mock.h"
#include "epoll_manager.h"
#include "ringloop.h"

static void configure_pool(etcd_state_client_mock_t *mock)
{
    mock->set("/vitastor/config/pools", json11::Json::object {
        { "1", json11::Json::object {
            { "name", "hddpool" },
            { "scheme", "replicated" },
            { "pg_size", 2 },
            { "pg_minsize", 1 },
            { "pg_count", 1 },
            { "failure_domain", "osd" },
            { "immediate_commit", "none" },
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
    mock->set("/vitastor/history/last_clean_pgs", json11::Json::object {
        { "items", json11::Json::object {
            { "1", json11::Json::object {
                { "1", json11::Json::object {
                    { "osd_set", json11::Json::array { 1, 2 } },
                    { "primary", 1 },
                } }
            } }
        } }
    });
    mock->set("/vitastor/pg/history/1/1", json11::Json::object {
        { "epoch", 1 },
        { "all_peers", json11::Json::array { 3, 5 } },
        { "osd_sets", json11::Json::array { json11::Json::array { 3, 5 } } },
    });
}

void test_rm_osd_history_retry()
{
    timerfd_manager_t *cli_tfd = new timerfd_manager_t([](int fd, bool wr, std::function<void(int, int)> callback){});
    etcd_mock_t store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, cli_tfd, json11::Json::object{}, std::unique_ptr<etcd_state_client_t>(mock));
    configure_pool(mock);
    mock->resume();

    ring_loop_t *ringloop = new ring_loop_t(RINGLOOP_DEFAULT_SIZE);
    epoll_manager_t *epmgr = new epoll_manager_t(NULL);
    delete epmgr->tfd;
    epmgr->tfd = new timerfd_manager_t(NULL);

    cli_tool_t tool;
    tool.cli = cli;
    tool.ringloop = ringloop;
    tool.epmgr = epmgr;

    mock->pause();
    cli_result_t result = {};
    auto cb = tool.start_rm_osd(json11::Json::object {
        { "osd_id", 5 },
        { "force", true },
        { "etcd_tx_retry_ms", 100 },
        { "etcd_tx_retries", 5 },
    });

    // Initial range read of /pg/config and /history/last_clean_pgs
    assert(!cb(result));
    assert(mock->queue.size() == 1);
    mock->resume(1);
    // Build and send the OSD removal transaction
    assert(!cb(result));
    assert(mock->queue.size() == 1);
    mock->resume(1);
    // Build and send the first PG history transaction
    assert(!cb(result));
    assert(mock->queue.size() == 1);
    assert(tool.waiting == 1);
    assert(cli->st_cli->pool_config.at(1).pg_config.at(1).all_peers ==
        std::vector<osd_num_t>({ 3, 5 }));

    // Concurrent monitor rewrite of the same history key after our watch revision,
    // not yet delivered to rm-osd's local cache
    std::string new_history = json11::Json(json11::Json::object {
        { "epoch", 2 },
        { "all_peers", json11::Json::array { 3, 5 } },
        { "osd_sets", json11::Json::array { json11::Json::array { 3, 5 } } },
    }).dump();
    store.data["/vitastor/pg/history/1/1"] = (etcd_mock_key_data_t){
        .value = new_history,
        .mod_revision = ++store.mod_revision,
        .lease_id = 0,
    };
    // Simulate the client's watch progress advancing to that revision
    mock->etcd_watch_revision_pg = store.mod_revision;

    // The first history transaction fails its MOD compare
    mock->resume(1);
    assert(!cb(result));
    // Fixed code waits retry_wait for a retry; buggy code reported success without a txn
    assert(!result.err);
    assert(tool.waiting == 1);
    assert(mock->queue.size() == 0);

    // Fire the retry timer and send the rebuilt history transaction
    epmgr->tfd->tick((timespec){ .tv_sec = 1, .tv_nsec = 0 });
    assert(tool.waiting == 0);
    assert(!cb(result));
    assert(mock->queue.size() == 1);
    mock->resume(1);
    bool done = cb(result);
    assert(done);
    assert(result.err == 0);

    auto & hist_data = store.data.at("/vitastor/pg/history/1/1");
    std::string parse_err;
    auto hist = json11::Json::parse(hist_data.value, parse_err);
    assert(parse_err == "");
    for (auto & osd: hist["all_peers"].array_items())
        assert(osd.uint64_value() != 5);
    for (auto & osd_set: hist["osd_sets"].array_items())
        for (auto & osd: osd_set.array_items())
            assert(osd.uint64_value() != 5);

    delete epmgr;
    delete ringloop;
    delete cli;
    delete cli_tfd;
    printf("[ok] rm-osd history retry after CAS conflict\n");
}

// mark_deleted() serialized copies of the inode configs with deleted=true for
// its etcd transaction, but must not mutate the shared inode_config cache until
// the transaction succeeds. A failed CAS (or a concurrent request reading the
// cache while it is in flight) would otherwise persist deleted=true on a live
// image.
static void test_failed_mark_deleted_does_not_corrupt_cache()
{
    timerfd_manager_t *tfd = new timerfd_manager_t([](int, bool, std::function<void(int, int)>) {});
    ring_loop_t ringloop(8);
    etcd_mock_t etcd_store;
    etcd_state_client_mock_t *mock = new etcd_state_client_mock_t(etcd_store);
    mock->pause();
    cluster_client_t *cli = new cluster_client_t(NULL, tfd, json11::Json::object{}, std::unique_ptr<etcd_state_client_t>(mock));
    cli_tool_t tool;
    tool.cli = cli;
    tool.ringloop = &ringloop;
    tool.json_output = true;

    mock->set("/vitastor/config/pools", json11::Json::object {
        { "1", json11::Json::object {
            { "name", "testpool" },
            { "scheme", "replicated" },
            { "pg_size", 2 },
            { "pg_minsize", 1 },
            { "pg_count", 1 },
            { "failure_domain", "osd" },
            { "immediate_commit", "all" },
        } }
    });
    mock->set("/vitastor/config/inode/1/1", json11::Json::object {
        { "name", "parent" },
        { "size", (uint64_t)4096 },
    });
    mock->set("/vitastor/config/inode/1/2", json11::Json::object {
        { "name", "child" },
        { "size", (uint64_t)4096 },
        { "parent_id", (uint64_t)INODE_WITH_POOL(1, 1) },
    });
    mock->resume();
    assert(cli->st_cli->inode_config.count(INODE_WITH_POOL(1, 1)));
    assert(cli->st_cli->inode_config.count(INODE_WITH_POOL(1, 2)));

    mock->pause();
    cli_result_t result = {};
    auto cb = tool.start_rm(json11::Json::object {
        { "from", "parent" },
        { "to", "child" },
    });
    assert(!cb(result));
    assert(tool.waiting == 1);
    assert(mock->queue.size() == 1);
    // The transaction payload asks for deleted=true, but the shared cache
    // entries must still be untouched while the request is in flight.
    assert(!cli->st_cli->inode_config.at(INODE_WITH_POOL(1, 1)).deleted);
    assert(!cli->st_cli->inode_config.at(INODE_WITH_POOL(1, 2)).deleted);

    // Concurrent modification of a chain member makes the CAS fail without a
    // watch event for our cache entries (the etcd value is what the other writer
    // wrote, not deleted=true)
    etcd_store.data.at("/vitastor/config/inode/1/1").mod_revision =
        etcd_store.data.at("/vitastor/config/inode/1/1").mod_revision + 100;
    mock->resume();
    assert(cb(result));
    assert(result.err == EAGAIN);
    assert(!cli->st_cli->inode_config.at(INODE_WITH_POOL(1, 1)).deleted);
    assert(!cli->st_cli->inode_config.at(INODE_WITH_POOL(1, 2)).deleted);
    assert(etcd_store.data.at("/vitastor/config/inode/1/1").value.find("deleted") == std::string::npos);
    assert(etcd_store.data.at("/vitastor/config/inode/1/2").value.find("deleted") == std::string::npos);

    delete cli;
    delete tfd;
    printf("[ok] test_failed_mark_deleted_does_not_corrupt_cache\n");
}

int main(int argc, char *argv[])
{
    test_rm_osd_history_retry();
    test_failed_mark_deleted_does_not_corrupt_cache();
    return 0;
}
