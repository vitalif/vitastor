// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "osd.h"
#include "osd_primary.h"

#define FLUSH_BATCH 512

static_assert(FLUSH_BATCH <= MAX_SIMPLE_PAYLOAD_SIZE / sizeof(obj_ver_id));

void osd_t::submit_pg_flush_ops(pg_t & pg)
{
    if (pg.flush_actions.empty())
    {
        // Nothing to flush, an empty batch would make the PG hang
        pg.state = pg.state & ~PG_HAS_UNCLEAN;
        report_pg_state(pg);
        return;
    }
    pg_flush_batch_t *fb = new pg_flush_batch_t();
    pg.flush_batch = fb;
    auto it = pg.flush_actions.begin(), prev_it = pg.flush_actions.begin();
    bool first = true;
    while (it != pg.flush_actions.end())
    {
        if (!first &&
            (it->first.oid.inode != prev_it->first.oid.inode ||
                (it->first.oid.stripe & ~STRIPE_MASK) != (prev_it->first.oid.stripe & ~STRIPE_MASK)) &&
            (fb->rollback_lists[it->first.osd_num].size() >= FLUSH_BATCH ||
                fb->stable_lists[it->first.osd_num].size() >= FLUSH_BATCH))
        {
            // Stop only at the object boundary
            break;
        }
        it->second.submitted = true;
        if (it->second.rollback)
        {
            fb->flush_objects++;
            fb->rollback_lists[it->first.osd_num].push_back((obj_ver_id){
                .oid = it->first.oid,
                .version = it->second.rollback_to,
            });
        }
        if (it->second.make_stable)
        {
            fb->flush_objects++;
            fb->stable_lists[it->first.osd_num].push_back((obj_ver_id){
                .oid = it->first.oid,
                .version = it->second.stable_to,
            });
        }
        prev_it = it;
        first = false;
        it++;
    }
    if (pg.epoch > pg.reported_epoch)
    {
        // Flushes wait until the history with the holders of their versions is reported
        // Report it like a write does, with the current OSD set: the first write of this epoch won't
        report_epoch(pg);
        return;
    }
    submit_flush_batch(pg);
}

void osd_t::submit_flush_batch(pg_t & pg)
{
    pg_flush_batch_t *fb = pg.flush_batch;
    for (auto & l: fb->rollback_lists)
    {
        if (l.second.size() > 0)
        {
            fb->flush_ops++;
            if (!submit_flush_op(pg.pool_id, pg.pg_num, fb, true, l.first, l.second.size(), l.second.data()))
                return;
        }
    }
    for (auto & l: fb->stable_lists)
    {
        if (l.second.size() > 0)
        {
            fb->flush_ops++;
            if (!submit_flush_op(pg.pool_id, pg.pg_num, fb, false, l.first, l.second.size(), l.second.data()))
                return;
        }
    }
}

void osd_t::handle_flush_op(bool rollback, pool_id_t pool_id, pg_num_t pg_num, pg_flush_batch_t *fb, osd_num_t peer_osd, int retval)
{
    if (in_destruction)
    {
        // Teardown: don't complete flush batches (and never repeer) on a dying OSD
        return;
    }
    if (log_level > 2)
    {
        printf("[PG %u/%u] flush batch %jx completed on OSD %ju with result %d\n",
            pool_id, pg_num, (uint64_t)fb, peer_osd, retval);
    }
    pool_pg_num_t pg_id = { .pool_id = pool_id, .pg_num = pg_num };
    if (pgs.find(pg_id) == pgs.end() || pgs[pg_id].flush_batch != fb)
    {
        // Throw the result away
        return;
    }
    if (retval != 0)
    {
        fb->flush_errors++;
        printf("Error while doing flush on OSD %ju: %d (%s)\n", peer_osd, retval, strerror(-retval));
        if (peer_osd != this->osd_num && retval != -EAGAIN)
        {
            auto peer_it = msgr.osd_peers.find(peer_osd);
            if (peer_it != msgr.osd_peers.end())
            {
                // stop_client won't repeer the PG because flush_batch is not deleted yet
                msgr.stop_client(peer_it->second->client_id);
            }
        }
    }
    auto errors = fb->flush_errors;
    fb->flush_done++;
    if (fb->flush_done == fb->flush_ops)
    {
        // This flush batch is done
        auto & pg = pgs.at(pg_id);
        delete fb;
        pg.flush_batch = NULL;
        if (errors > 0)
        {
            // Repeer the PG on errors
            if (pg.state & PG_ACTIVE)
                repeer_pg(pg);
            else
                continue_pg(pg);
            return;
        }
        std::vector<osd_op_t*> continue_ops;
        auto it = pg.flush_actions.begin(), prev_it = it;
        while (1)
        {
            if (it == pg.flush_actions.end() || !it->second.submitted ||
                it->first.oid.inode != prev_it->first.oid.inode ||
                (it->first.oid.stripe & ~STRIPE_MASK) != (prev_it->first.oid.stripe & ~STRIPE_MASK))
            {
                pg.ver_override.erase((object_id){
                    .inode = prev_it->first.oid.inode,
                    .stripe = (prev_it->first.oid.stripe & ~STRIPE_MASK),
                });
                auto wr_it = pg.write_queue.find((object_id){
                    .inode = prev_it->first.oid.inode,
                    .stripe = (prev_it->first.oid.stripe & ~STRIPE_MASK),
                });
                if (wr_it != pg.write_queue.end())
                {
                    if (log_level > 2)
                    {
                        printf("[PG %u/%u] continuing write %jx to object %jx:%jx after flush\n",
                            pool_id, pg_num, (uint64_t)wr_it->second, wr_it->first.inode, wr_it->first.stripe);
                    }
                    continue_ops.push_back(wr_it->second);
                }
            }
            if (it == pg.flush_actions.end() || !it->second.submitted)
            {
                if (it != pg.flush_actions.begin())
                {
                    pg.flush_actions.erase(pg.flush_actions.begin(), it);
                }
                break;
            }
            prev_it = it++;
        }
        if (!pg.flush_actions.size())
        {
            pg.state = pg.state & ~PG_HAS_UNCLEAN;
            report_pg_state(pg);
        }
        for (osd_op_t *op: continue_ops)
        {
            pg_continue_queued_op(op);
        }
        continue_pg(pg);
    }
}

bool osd_t::submit_flush_op(pool_id_t pool_id, pg_num_t pg_num, pg_flush_batch_t *fb, bool rollback, osd_num_t peer_osd, int count, obj_ver_id *data)
{
    osd_op_t *op = new osd_op_t();
    pending_owned_ops.insert(op);
    // Copy buffer so it gets freed along with the operation
    op->buf = malloc_or_die(sizeof(obj_ver_id) * count);
    memcpy(op->buf, data, sizeof(obj_ver_id) * count);
    if (log_level > 2)
    {
        printf(
            "[PG %u/%u] flush batch %jx on OSD %ju: %s objects: ",
            pool_id, pg_num, (uint64_t)fb, peer_osd, rollback ? "rollback" : "stabilize"
        );
        for (int i = 0; i < count; i++)
        {
            printf(i > 0 ? ", %jx:%jx v%ju" : "%jx:%jx v%ju", data[i].oid.inode, data[i].oid.stripe, data[i].version);
        }
        printf("\n");
    }
    if (peer_osd == this->osd_num)
    {
        // local
        clock_gettime(CLOCK_REALTIME, &op->tv_begin);
        op->bs_op = new blockstore_op_t((blockstore_op_t){
            .opcode = (uint64_t)(rollback ? BS_OP_ROLLBACK : BS_OP_STABLE),
            .callback = [this, op, pool_id, pg_num, fb](blockstore_op_t *bs_op)
            {
                add_bs_subop_stats(op);
                handle_flush_op(bs_op->opcode == BS_OP_ROLLBACK, pool_id, pg_num, fb, this->osd_num, bs_op->retval);
                delete op->bs_op;
                op->bs_op = NULL;
                pending_owned_ops.erase(op);
                delete op;
            },
            {
                .len = (uint32_t)count,
            },
            .buf = (uint8_t*)op->buf,
        });
        bs->enqueue_op(op->bs_op);
    }
    else
    {
        // Peer
        op->op_type = OSD_OP_OUT;
        op->iov.push_back(op->buf, count * sizeof(obj_ver_id));
        op->req = (osd_any_op_t){
            .sec_stab = {
                .header = {
                    .magic = SECONDARY_OSD_OP_MAGIC,
                    .opcode = (uint64_t)(rollback ? OSD_OP_SEC_ROLLBACK : OSD_OP_SEC_STABILIZE),
                },
                .len = count * sizeof(obj_ver_id),
            },
        };
        op->callback = [this, pool_id, pg_num, fb, peer_osd](osd_op_t *op)
        {
            handle_flush_op(op->req.hdr.opcode == OSD_OP_SEC_ROLLBACK, pool_id, pg_num, fb, peer_osd, op->reply.hdr.retval);
            pending_owned_ops.erase(op);
            delete op;
        };
        if (!submit_to_osd(op, peer_osd))
        {
            return false;
        }
    }
    return true;
}

static uint64_t monotonic_us()
{
    timespec tv;
    clock_gettime(CLOCK_MONOTONIC, &tv);
    return tv.tv_sec*1000000 + tv.tv_nsec/1000;
}

bool osd_t::pick_next_recovery(osd_recovery_op_t &op, uint64_t now_us)
{
    if (!pgs.size())
    {
        return false;
    }
    // Degraded objects (recovery) and tombstones (cleanup) take turns,
    // misplaced objects (rebalance) wait until both have nothing to pick
    int other = recovery_pick == OSD_REC_DEGRADED ? OSD_REC_TOMBSTONE : OSD_REC_DEGRADED;
    for (int tried = 0; tried < OSD_REC_MAX; tried++)
    {
        int kind = tried == 0 ? recovery_pick : (tried == 1 ? other : OSD_REC_MISPLACED);
        if ((kind == OSD_REC_DEGRADED && no_recovery) || (kind == OSD_REC_MISPLACED && no_rebalance))
        {
            continue;
        }
        // Don't try to "recover" misplaced objects if "recovery" would make them degraded
        auto mask = kind == OSD_REC_DEGRADED ? (PG_ACTIVE | PG_HAS_DEGRADED) :
            kind == OSD_REC_MISPLACED ? (PG_ACTIVE | PG_DEGRADED | PG_HAS_MISPLACED) : (PG_ACTIVE | PG_HAS_TOMB);
        auto check = kind == OSD_REC_DEGRADED ? (PG_ACTIVE | PG_HAS_DEGRADED) :
            kind == OSD_REC_MISPLACED ? (PG_ACTIVE | PG_HAS_MISPLACED) : (PG_ACTIVE | PG_HAS_TOMB);
        // Each kind restarts from its own last object, then rescans from the beginning
        auto & last_pg = recovery_last_pg[kind];
        auto & last_oid = recovery_last_oid[kind];
        bool from_start = !last_pg.pool_id;
    restart:
        for (auto pg_it = pgs.lower_bound(last_pg); pg_it != pgs.end(); pg_it++)
        {
            auto & src = kind == OSD_REC_DEGRADED ? pg_it->second.degraded_objects :
                kind == OSD_REC_MISPLACED ? pg_it->second.misplaced_objects : pg_it->second.tomb_objects;
            if ((pg_it->second.state & mask) != check || pg_it->second.recovery_retry_us > now_us || !src.size())
                continue;
            if (kind == OSD_REC_TOMBSTONE)
            {
                if (pg_it->second.state & PG_LEFT_ON_DEAD)
                    continue;
            }
            else
            {
                auto pool_it = st_cli->pool_config.find(pg_it->first.pool_id);
                if (pool_it != st_cli->pool_config.end() && pool_it->second.backfillfull)
                {
                    // Skip the pool
                    last_pg = { .pool_id = pg_it->first.pool_id+1, .pg_num = 0 };
                    last_oid = {};
                    goto restart;
                }
            }
            // Restart scanning from the next object
            for (auto obj_it = src.upper_bound(pg_it->first == last_pg ? last_oid : object_id{}); obj_it != src.end(); obj_it++)
            {
                if (kind == OSD_REC_TOMBSTONE)
                {
                    // Cleanup must wait for the fsync of tombstone and misplaced deletions
                    auto erase_it = pg_it->second.unsynced_deletes.find(obj_it->first);
                    if (erase_it != pg_it->second.unsynced_deletes.end() &&
                        erase_it->second > sync_del_done)
                        continue;
                }
                if (recovery_ops.find(obj_it->first) == recovery_ops.end())
                {
                    op.kind = kind;
                    if (kind != OSD_REC_MISPLACED)
                        recovery_pick = kind == OSD_REC_DEGRADED ? OSD_REC_TOMBSTONE : OSD_REC_DEGRADED;
                    last_pg = pg_it->first;
                    last_oid = op.oid = obj_it->first;
                    // Switch to another PG after recovery_pg_switch operations
                    // to always mix all PGs during recovery but still benefit
                    // from recovery queue depth greater than 1
                    if (++recovery_pg_done[kind] >= recovery_pg_switch)
                    {
                        recovery_pg_done[kind] = 0;
                        last_pg.pg_num++;
                        last_oid = {};
                    }
                    return true;
                }
            }
        }
        last_pg = {};
        last_oid = {};
        if (!from_start)
        {
            from_start = true;
            goto restart;
        }
    }
    return false;
}

void osd_t::submit_recovery_op(osd_recovery_op_t *op)
{
    if (log_level > 2)
    {
        printf("Submitting recovery operation for %jx:%jx (%s)\n", op->oid.inode, op->oid.stripe,
            op->kind == OSD_REC_TOMBSTONE ? "tombstone cleanup" : (op->kind == OSD_REC_MISPLACED ? "misplaced" : "degraded"));
    }
    if (op->kind == OSD_REC_TOMBSTONE)
    {
        // Tombstone cleanup runs as an internal write-like operation
        osd_op_t *cleanup_op = new osd_op_t();
        osd_primary_op_data_t *od = (osd_primary_op_data_t*)calloc_or_die(1, sizeof(osd_primary_op_data_t));
        od->oid = op->oid;
        od->recovery_op = op;
        cleanup_op->op_type = OSD_OP_IN;
        cleanup_op->client_id = SELF_CLIENT;
        cleanup_op->op_data = od;
        cleanup_op->req = (osd_any_op_t){ .rw = {
            .header = {
                .magic = SECONDARY_OSD_OP_MAGIC,
                .opcode = OSD_OP_TOMB_CLEANUP,
            },
            .inode = op->oid.inode,
        } };
        cleanup_op->callback = [this, op](osd_op_t *qop)
        {
            // Deletes the queue op (op->osd_op) and the recovery_ops entry
            finish_recovery_op(op);
        };
        op->osd_op = cleanup_op;
        exec_op(cleanup_op);
        return;
    }
    op->osd_op = new osd_op_t();
    op->osd_op->op_type = OSD_OP_OUT;
    op->osd_op->req = (osd_any_op_t){
        .rw = {
            .header = {
                .magic = SECONDARY_OSD_OP_MAGIC,
                .id = 1,
                .opcode = OSD_OP_WRITE,
            },
            .inode = op->oid.inode,
            .offset = op->oid.stripe,
            .len = 0,
        },
    };
    op->osd_op->client_id = SELF_CLIENT;
    op->osd_op->callback = [this, op](osd_op_t *osd_op)
    {
        ringloop->set_immediate([this, op]()
        {
            auto pg_it = pgs.find((pool_pg_num_t){ .pool_id = INODE_POOL(op->oid.inode), .pg_num = map_to_pg(op->oid) });
            uint64_t now_us = monotonic_us();
            if (op->osd_op->reply.hdr.retval < 0)
            {
                // Error recovering object
                // EPIPE is totally harmless (peer is gone), others like EIO/EDOM may be not
                // and usually repeat (ENOSPC too), so pause the PG's recovery instead of spinning
                uint64_t retry_ms = 0;
                if (op->osd_op->reply.hdr.retval != -EPIPE && pg_it != pgs.end())
                {
                    auto & pg = pg_it->second;
                    if (pg.recovery_retry_us <= now_us)
                    {
                        pg.recovery_backoff_us = pg.recovery_backoff_us
                            ? std::min(pg.recovery_backoff_us*2, (uint64_t)RECOVERY_RETRY_MAX_US) : RECOVERY_RETRY_MIN_US;
                        pg.recovery_retry_us = now_us + pg.recovery_backoff_us;
                    }
                    retry_ms = (pg.recovery_retry_us - now_us) / 1000;
                }
                printf(
                    "[PG %u/%u] Recovery operation failed with object %jx:%jx: error %jd, retrying in %ju ms\n",
                    INODE_POOL(op->oid.inode), map_to_pg(op->oid),
                    op->oid.inode, op->oid.stripe, op->osd_op->reply.hdr.retval, retry_ms
                );
            }
            else
            {
                // An operation started before the pause doesn't end it
                if (pg_it != pgs.end() && pg_it->second.recovery_retry_us <= now_us)
                {
                    pg_it->second.recovery_backoff_us = 0;
                }
                if (log_level > 2)
                {
                    printf("Recovery operation done for %jx:%jx\n", op->oid.inode, op->oid.stripe);
                }
            }
            finish_recovery_op(op);
        });
    };
    exec_op(op->osd_op);
}

void osd_t::apply_recovery_tune_interval()
{
    if (rtune_timer_id >= 0)
    {
        tfd->clear_timer(rtune_timer_id);
        rtune_timer_id = -1;
    }
    if (recovery_tune_interval != 0)
    {
        rtune_timer_id = this->tfd->set_timer(recovery_tune_interval*1000, true, [this](int timer_id)
        {
            tune_recovery();
        });
    }
    else
    {
        recovery_target_sleep_us = recovery_sleep_us;
    }
}

void osd_t::finish_recovery_op(osd_recovery_op_t *op)
{
    // CAREFUL! op = &recovery_ops[op->oid]. Don't access op->* after recovery_ops.erase()
    delete op->osd_op;
    op->osd_op = NULL;
    recovery_ops.erase(op->oid);
    if (immediate_commit != IMMEDIATE_ALL)
    {
        recovery_done++;
        if (recovery_done >= recovery_sync_batch)
        {
            // Force sync every <recovery_sync_batch> operations
            // This is required not to pile up an excessive amount of delete operations
            autosync();
            recovery_done = 0;
        }
    }
    continue_recovery();
}

void osd_t::tune_recovery()
{
    static int accounted_ops[] = {
        OSD_OP_SEC_READ, OSD_OP_SEC_WRITE, OSD_OP_SEC_WRITE_STABLE,
        OSD_OP_SEC_STABILIZE, OSD_OP_SEC_SYNC, OSD_OP_SEC_DELETE, OSD_OP_SEC_TOMBSTONE
    };
    uint64_t total_client_usec = 0, total_recovery_usec = 0, recovery_count = 0;
    for (int i = 0; i < sizeof(accounted_ops)/sizeof(accounted_ops[0]); i++)
    {
        total_client_usec += (msgr.stats.op_stat_sum[accounted_ops[i]]
            - rtune_prev_stats.op_stat_sum[accounted_ops[i]]);
        total_recovery_usec += (msgr.recovery_stats.op_stat_sum[accounted_ops[i]]
            - rtune_prev_recovery_stats.op_stat_sum[accounted_ops[i]]);
        recovery_count += (msgr.recovery_stats.op_stat_count[accounted_ops[i]]
            - rtune_prev_recovery_stats.op_stat_count[accounted_ops[i]]);
        rtune_prev_stats.op_stat_sum[accounted_ops[i]] = msgr.stats.op_stat_sum[accounted_ops[i]];
        rtune_prev_recovery_stats.op_stat_sum[accounted_ops[i]] = msgr.recovery_stats.op_stat_sum[accounted_ops[i]];
        rtune_prev_recovery_stats.op_stat_count[accounted_ops[i]] = msgr.recovery_stats.op_stat_count[accounted_ops[i]];
    }
    total_client_usec -= total_recovery_usec;
    if (recovery_count == 0)
    {
        return;
    }
    // example:
    // total 3 GB/s
    // recovery queue 1
    // 120 OSDs
    // EC 5+3
    // 128kb block_size => 640kb object
    // 3000*1024/640/120 = 40 MB/s per OSD = 64 recovered objects per OSD
    //   = 64*8*2 subops = 1024 recovery subop iops
    // 8 recovery subop queue
    // => subop avg latency = 0.0078125 sec
    // utilisation = 8
    // target util 1
    // intuitively target latency should be 8x of real
    // target_lat = rtune_avg_lat * utilisation / target_util
    //            = rtune_avg_lat * rtune_avg_lat * rtune_avg_iops / target_util
    //            = 0.0625
    // recovery utilisation will be 1
    rtune_client_util = total_client_usec/1000000.0/recovery_tune_interval;
    rtune_target_util = (rtune_client_util < recovery_tune_client_util_low
        ? recovery_tune_util_high
        : recovery_tune_util_low + (rtune_client_util >= recovery_tune_client_util_high
            ? 0 : (recovery_tune_util_high-recovery_tune_util_low)*
                (recovery_tune_client_util_high-rtune_client_util)/(recovery_tune_client_util_high-recovery_tune_client_util_low)
        )
    );
    rtune_avg_lat = total_recovery_usec/recovery_count;
    uint64_t target_lat = rtune_avg_lat * rtune_avg_lat/1000000.0 * recovery_count/recovery_tune_interval / rtune_target_util;
    auto sleep_us = target_lat > rtune_avg_lat+recovery_tune_sleep_min_us ? target_lat-rtune_avg_lat : 0;
    if (sleep_us > recovery_tune_sleep_cutoff_us)
    {
        return;
    }
    if (recovery_target_sleep_items.size() != recovery_tune_agg_interval)
    {
        recovery_target_sleep_items.resize(recovery_tune_agg_interval);
        for (int i = 0; i < recovery_tune_agg_interval; i++)
            recovery_target_sleep_items[i] = 0;
        recovery_target_sleep_total = 0;
        recovery_target_sleep_cur = 0;
        recovery_target_sleep_count = 0;
    }
    recovery_target_sleep_total -= recovery_target_sleep_items[recovery_target_sleep_cur];
    recovery_target_sleep_items[recovery_target_sleep_cur] = sleep_us;
    recovery_target_sleep_cur = (recovery_target_sleep_cur+1) % recovery_tune_agg_interval;
    recovery_target_sleep_total += sleep_us;
    if (recovery_target_sleep_count < recovery_tune_agg_interval)
        recovery_target_sleep_count++;
    recovery_target_sleep_us = recovery_target_sleep_total / recovery_target_sleep_count;
    if (log_level > 1)
    {
        printf(
            "[OSD %ju] auto-tune: client util: %.2f, recovery util: %.2f, lat: %ju us -> target util %.2f, delay %ju us\n",
            osd_num, rtune_client_util, total_recovery_usec/1000000.0/recovery_tune_interval,
            rtune_avg_lat, rtune_target_util, recovery_target_sleep_us
        );
    }
}

// Just trigger write requests for degraded objects. They'll be recovered during writing
bool osd_t::continue_recovery()
{
    // One time for picking and the retry timer, or a pause ending in between is lost
    uint64_t now_us = monotonic_us();
    while (recovery_ops.size() < recovery_queue_depth)
    {
        osd_recovery_op_t op;
        if (pick_next_recovery(op, now_us))
        {
            recovery_ops[op.oid] = op;
            submit_recovery_op(&recovery_ops[op.oid]);
        }
        else
        {
            schedule_recovery_retry(now_us);
            return false;
        }
    }
    return true;
}

// Wake recovery up when the nearest paused PG may be retried
void osd_t::schedule_recovery_retry(uint64_t now_us)
{
    uint64_t retry_us = 0;
    for (auto & pgp: pgs)
    {
        if (pgp.second.recovery_retry_us > now_us && (!retry_us || retry_us > pgp.second.recovery_retry_us))
        {
            retry_us = pgp.second.recovery_retry_us;
        }
    }
    if (recovery_retry_timer_id >= 0)
    {
        tfd->clear_timer(recovery_retry_timer_id);
        recovery_retry_timer_id = -1;
    }
    if (retry_us)
    {
        uint64_t cur_us = monotonic_us();
        recovery_retry_timer_id = tfd->set_timer_us(retry_us > cur_us ? retry_us - cur_us : 1, false, [this](int timer_id)
        {
            recovery_retry_timer_id = -1;
            peering_state = peering_state | OSD_RECOVERING;
            ringloop->wakeup();
        });
    }
}
