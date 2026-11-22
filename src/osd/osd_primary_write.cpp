// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "osd_primary.h"
#include "allocator.h"

static bool has_flush_actions(pg_t & pg, const object_id & oid)
{
    auto act_it = pg.flush_actions.lower_bound((obj_piece_id_t){
        .oid = oid,
        .osd_num = 0,
    });
    return act_it != pg.flush_actions.end() &&
        act_it->first.oid.inode == oid.inode &&
        (act_it->first.oid.stripe & ~STRIPE_MASK) == oid.stripe;
}

bool osd_t::check_write_queue(osd_op_t *cur_op, pg_t & pg)
{
    osd_primary_op_data_t *op_data = cur_op->op_data;
    op_data->st = 1;
    // First check if PG is not active anymore
    if (!(pg.state & PG_ACTIVE))
    {
        pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
        return false;
    }
    // Check if actions are pending for this object: uncommitted flushes. A
    // running tombstone cleanup needs no special marker: it is an operation
    // in this very queue, so the collision check below parks writers behind it
    if ((pg.state & PG_HAS_UNCLEAN) && has_flush_actions(pg, op_data->oid))
    {
        pg.write_queue.emplace(op_data->oid, cur_op);
        return false;
    }
    // Check if there are other write requests to the same object
    auto vo_it = pg.write_queue.find(op_data->oid);
    if (vo_it != pg.write_queue.end())
    {
        pg.write_queue.emplace(op_data->oid, cur_op);
        return false;
    }
    pg.write_queue.emplace(op_data->oid, cur_op);
    return true;
}

// Fail operations waiting for flush_actions at the head of the write queue (see
// check_write_queue): they are only continued by a successful flush of an active PG
void osd_t::pg_cancel_flush_waiting_ops(pg_t & pg)
{
    if (!pg.flush_actions.size())
    {
        return;
    }
    std::vector<std::pair<object_id, osd_op_t*>> waiting;
    for (auto it = pg.write_queue.begin(); it != pg.write_queue.end(); it = pg.write_queue.upper_bound(it->first))
    {
        if (has_flush_actions(pg, it->first))
        {
            waiting.push_back(*it);
        }
    }
    for (auto & w: waiting)
    {
        pg_cancel_write_queue(pg, w.second, w.first, -EPIPE);
    }
}

void osd_t::continue_primary_write(osd_op_t *cur_op)
{
    if (!cur_op->op_data && !prepare_primary_rw(cur_op))
    {
        return;
    }
    osd_primary_op_data_t *op_data = cur_op->op_data;
    // Set when the head is a recorded deletion; only paths that run retry_1
    // read it, and retry_1 always assigns it first
    int tomb_head;
    auto & pg = *cur_op->op_data->pg;
    if (op_data->st == 1)      goto resume_1;
    else if (op_data->st == 2) goto resume_2;
    else if (op_data->st == 3) goto resume_3;
    else if (op_data->st == 4) goto resume_4;
    else if (op_data->st == 5) goto resume_5;
    else if (op_data->st == 6) goto resume_6;
    else if (op_data->st == 7) goto resume_7;
    else if (op_data->st == 8) goto resume_8;
    else if (op_data->st == 9) goto resume_9;
    else if (op_data->st == 10) goto resume_10;
    else if (op_data->st == 11) goto resume_11;
    else if (op_data->st == 12) goto resume_12;
    assert(op_data->st == 0);
    if (!check_write_queue(cur_op, pg))
    {
        return;
    }
resume_1:
    // Determine blocks to read and write
    // Missing chunks are allowed to be overwritten even in incomplete objects
    // FIXME: Allow to do small writes to the old (degraded/misplaced) OSD set for lower performance impact
    pg_osd_set_state_t *old_state;
    old_state = op_data->object_state;
    op_data->prev_set = get_object_osd_set(pg, op_data->oid, &op_data->object_state);
    if (op_data->object_state != old_state)
    {
        if (old_state)
            deref_object_state(pg, &old_state, true);
        if (op_data->object_state)
        {
            // Protect object_state from being freed by a parallel read operation changing it
            op_data->object_state->ref_count++;
        }
    }
retry_1:
    // A recorded deletion is its own head: the state cache (kept current by
    // peering adoption and by every settled write) already holds the exact
    // version that any write over it must land above
    tomb_head = op_data->object_state && (op_data->object_state->state & OBJ_TOMB);
    op_data->flags &= ~(uint32_t)OP_DATA_ENOENT_OK;
    if (pg.scheme == POOL_SCHEME_REPLICATED)
    {
        // Simplified algorithm
        op_data->stripes[0].write_start = op_data->stripes[0].req_start;
        op_data->stripes[0].write_end = op_data->stripes[0].req_end;
        op_data->stripes[0].write_buf = cur_op->buf;
        if (pg.cur_set.data() != op_data->prev_set && (op_data->stripes[0].write_start != 0 ||
            op_data->stripes[0].write_end != bs_block_size))
        {
            if (op_data->object_state->state & OBJ_INCOMPLETE)
            {
                // Refuse partial overwrite of an incomplete (corrupted) object
                cur_op->reply.hdr.retval = -EIO;
                goto continue_others;
            }
            // Object is degraded/misplaced and will be moved to <write_osd_set>
            op_data->stripes[0].read_start = 0;
            op_data->stripes[0].read_end = bs_block_size;
            assert(!cur_op->rmw_buf);
            cur_op->rmw_buf = op_data->stripes[0].read_buf = memalign_or_die(MEM_ALIGNMENT, bs_block_size);
        }
    }
    else
    {
        assert(!cur_op->rmw_buf);
        cur_op->rmw_buf = calc_rmw(cur_op->buf, op_data->stripes, op_data->prev_set,
            pg.pg_size, pg.pg_data_size, pg.pg_cursize, pg.cur_set.data(), bs_block_size, clean_entry_bitmap_size,
            tomb_head);
        if (!cur_op->rmw_buf)
        {
            // Refuse partial overwrite of an incomplete object
            cur_op->reply.hdr.retval = -EIO;
            goto continue_others;
        }
    }
    if (!op_data->object_state)
    {
        op_data->flags |= OP_DATA_ENOENT_OK;
    }
    if (tomb_head)
    {
        // For a tombstone, only check 1 PG member to read version and NEVER read data
        for (int role = 0; role < op_data->stripe_count; role++)
        {
            osd_rmw_stripe_t *sl = &op_data->stripes[role];
            if (sl->read_buf && sl->read_start < sl->read_end)
            {
                memset(sl->read_buf, 0, sl->read_end - sl->read_start);
                sl->not_exists = true;
            }
        }
        int chosen = -1;
        for (int role = 0; role < pg.pg_size; role++)
        {
            if (op_data->prev_set[role] == this->osd_num || op_data->prev_set[role] != 0 && chosen == -1)
                chosen = role;
        }
        assert(chosen >= 0);
        op_data->fact_ver = 0;
        op_data->done = op_data->errors = op_data->drops = op_data->errcode = 0;
        op_data->n_subops = 1;
        op_data->subops = new osd_op_t[1];
        osd_rmw_stripe_t lookup_stripe = (osd_rmw_stripe_t){
            .osd_num = op_data->prev_set[chosen],
            .role = chosen,
        };
        submit_primary_subop(cur_op, &op_data->subops[0], &lookup_stripe, false, op_data->oid.inode, UINT64_MAX, false);
    }
    else
    {
        submit_primary_subops(SUBMIT_RMW_READ, UINT64_MAX, op_data->prev_set, cur_op);
    }
resume_2:
    if (op_data->n_subops > 0)
    {
        op_data->st = 2;
        return;
    }
resume_3:
    if (op_data->errors > 0)
    {
        if (op_data->errcode == -EIO || op_data->errcode == -EDOM)
        {
            // Mark object corrupted and retry
            pg_osd_set_state_t *new_object_state = mark_object_corrupted(pg, op_data->oid, op_data->object_state, op_data->stripes, true);
            if (new_object_state != op_data->object_state)
            {
                op_data->object_state = new_object_state;
                op_data->prev_set = op_data->object_state ? op_data->object_state->read_target.data() : pg.cur_set.data();
                if (cur_op->rmw_buf)
                {
                    free(cur_op->rmw_buf);
                    cur_op->rmw_buf = NULL;
                }
                // A retry of a mark-corrupted round must not carry the marks and counters of
                // the failed one: a stale not_exists would erase a chunk that answers fine now
                for (int role = 0; role < op_data->stripe_count; role++)
                {
                    op_data->stripes[role].read_error = false;
                    op_data->stripes[role].not_exists = false;
                    // calc_rmw re-plans missing too: a stale flag would make the RS
                    // decoder rebuild a row that this round reads or zeroes as a fact
                    op_data->stripes[role].missing = false;
                    op_data->stripes[role].osd_num = 0;
                    // Drop the previous round's read plan too: its buffer is freed below
                    // when the state changed, and the dispatch below recomputes everything
                    op_data->stripes[role].read_start = 0;
                    op_data->stripes[role].read_end = 0;
                    op_data->stripes[role].read_buf = NULL;
                }
                goto retry_1;
            }
        }
        deref_object_state(pg, &op_data->object_state, true);
        cur_op->reply.hdr.retval = op_data->errcode;
        goto continue_others;
    }
    if (!(pg.state & PG_ACTIVE))
    {
        // FIXME: Move cleanup to op_data destructor
        deref_object_state(pg, &op_data->object_state, true);
        pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
        return;
    }
    // Check CAS version
    if (cur_op->req.rw.version && op_data->fact_ver != (cur_op->req.rw.version-1))
    {
        deref_object_state(pg, &op_data->object_state, true);
        cur_op->reply.hdr.retval = -EINTR;
        cur_op->reply.rw.version = op_data->fact_ver;
        goto continue_others;
    }
    if (pg.scheme == POOL_SCHEME_REPLICATED)
    {
        // Set bitmap bits
        bitmap_set(op_data->stripes[0].bmp_buf, op_data->stripes[0].write_start,
            op_data->stripes[0].write_end-op_data->stripes[0].write_start, bs_bitmap_granularity);
        // Possibly copy new data from the request into the recovery buffer
        if (pg.cur_set.data() != op_data->prev_set && (op_data->stripes[0].write_start != 0 ||
            op_data->stripes[0].write_end != bs_block_size))
        {
            if (op_data->stripes[0].req_end > op_data->stripes[0].req_start)
            {
                memcpy(
                    (uint8_t*)op_data->stripes[0].read_buf + op_data->stripes[0].req_start,
                    op_data->stripes[0].write_buf,
                    op_data->stripes[0].req_end - op_data->stripes[0].req_start
                );
            }
            op_data->stripes[0].write_buf = op_data->stripes[0].read_buf;
            op_data->stripes[0].write_start = 0;
            op_data->stripes[0].write_end = bs_block_size;
        }
    }
    else
    {
        // For EC/XOR pools, save version override to make it impossible
        // for parallel reads to read different versions of data and parity
        pg.ver_override[op_data->oid] = op_data->fact_ver;
        // Recover missing stripes, calculate parity
        if (pg.scheme == POOL_SCHEME_XOR)
        {
            calc_rmw_parity_xor(op_data->stripes, pg.pg_size, op_data->prev_set, pg.cur_set.data(), bs_block_size, clean_entry_bitmap_size);
        }
        else if (pg.scheme == POOL_SCHEME_EC)
        {
            calc_rmw_parity_ec(op_data->stripes, pg.pg_size, pg.pg_data_size, op_data->prev_set, pg.cur_set.data(), bs_block_size, clean_entry_bitmap_size);
        }
    }
    // Allocate a version and send writes
    alloc_write_ver(pg, op_data);
resume_10:
    if (report_epoch(pg))
    {
        op_data->st = PG_EPOCH_WAIT_STATE;
        return;
    }
    if (!(pg.state & PG_ACTIVE))
    {
        pg.ver_override.erase(op_data->oid);
        deref_object_state(pg, &op_data->object_state, true);
        pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
        return;
    }
    op_data->flags &= ~OP_DATA_ENOENT_OK;
    submit_primary_subops(SUBMIT_WRITE, op_data->target_ver, pg.cur_set.data(), cur_op);
resume_4:
    if (op_data->n_subops > 0)
    {
        op_data->st = 4;
        return;
    }
resume_5:
    if (!(pg.state & PG_ACTIVE))
    {
        if (op_data->subops)
        {
            delete[] op_data->subops;
            op_data->subops = NULL;
        }
        pg.ver_override.erase(op_data->oid);
        deref_object_state(pg, &op_data->object_state, true);
        pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
        return;
    }
    if (op_data->errors > 0)
    {
        // Handle ENOSPC/EAGAIN/EDOM/ERANGE/EIO. If some subops fail, but others succeed,
        // next writes to the same object will also fail because they'll try
        // to overwrite the same version number which will result in EEXIST.
        // To fix it, we should mark the object as degraded for replicas,
        // and rollback successful part updates in case of EC.
        if (op_data->done > 0 && !op_data->drops)
        {
            if (pg.scheme != POOL_SCHEME_REPLICATED)
            {
                if (op_data->subops)
                {
                    delete[] op_data->subops;
                    op_data->subops = NULL;
                }
                submit_primary_rollback_subops(cur_op, pg.cur_set.data());
resume_11:
                if (op_data->n_subops > 0)
                {
                    op_data->st = 11;
                    return;
                }
resume_12:
                if (op_data->unstable_writes)
                {
                    delete[] op_data->unstable_writes;
                    op_data->unstable_writes = NULL;
                }
                // Ignore ROLLBACK errors - submit_primary_subops will repeer the PG if it fails
            }
            else
            {
                pg.ver_override.erase(op_data->oid);
                op_data->object_state = mark_partial_write(pg, cur_op);
            }
        }
        if (op_data->subops)
        {
            delete[] op_data->subops;
            op_data->subops = NULL;
        }
        pg.ver_override.erase(op_data->oid);
        deref_object_state(pg, &op_data->object_state, true);
        cur_op->reply.hdr.retval = op_data->errcode;
        goto continue_others;
    }
    if (pg.scheme != POOL_SCHEME_REPLICATED)
    {
        // Remove version override just after the write, but before stabilizing
        pg.ver_override.erase(op_data->oid);
    }
    if (op_data->object_state)
    {
        // Any kind of a non-clean object can have extra chunks, because we don't record objects
        // as degraded & misplaced or incomplete & misplaced at the same time. So try to remove extra chunks
        bool changed = false;
        if (immediate_commit != IMMEDIATE_ALL)
        {
            // We can't remove extra chunks yet if fsyncs are explicit, because
            // new copies may not be committed to stable storage yet
            // We can only remove extra chunks after a successful SYNC for this PG
            for (auto & chunk: op_data->object_state->osd_set)
            {
                // Check is the same as in submit_primary_del_subops()
                if (pg.scheme == POOL_SCHEME_REPLICATED
                    ? !contains_osd(pg.cur_set.data(), pg.pg_size, chunk.osd_num)
                    : (chunk.osd_num != pg.cur_set[chunk.role]))
                {
                    pg.copies_to_delete_after_sync.push_back((obj_ver_osd_t){
                        .osd_num = chunk.osd_num,
                        .oid = {
                            .inode = op_data->oid.inode,
                            .stripe = op_data->oid.stripe | (pg.scheme == POOL_SCHEME_REPLICATED ? 0 : chunk.role),
                        },
                        .version = op_data->fact_ver,
                    });
                    copies_to_delete_after_sync_count++;
                }
            }
            if (pg.copies_to_delete_after_sync.size() && !(pg.state & PG_HAS_MISPLACED))
            {
                // PG can't be active+clean until extra copies aren't removed, so mark it as PG_HAS_MISPLACED
                pg.state |= PG_HAS_MISPLACED;
                changed = true;
                this->pg_state_dirty.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
            }
        }
        // We must forget the unclean state of the object before deleting it
        // so the next reads don't accidentally read a deleted version
        // And it should be done at the same time as the removal of the version override.
        if (remove_object_from_state(op_data->oid, &op_data->object_state, pg, false))
        {
            changed = true;
        }
        if (changed)
        {
            report_pg_state(pg);
        }
        pg.clean_count++;
    }
resume_6:
resume_7:
    op_data->n_subops = 0;
    if (!remember_unstable_write(cur_op, pg, pg.cur_loc_set, 6))
    {
        return;
    }
    if (op_data->errors > 0)
    {
        deref_object_state(pg, &op_data->object_state, true);
        cur_op->reply.hdr.retval = op_data->errcode;
        goto continue_others;
    }
    if (!(pg.state & PG_ACTIVE))
    {
        deref_object_state(pg, &op_data->object_state, true);
        pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
        return;
    }
    if (op_data->orig_ver == 0)
    {
        // Object is created. A recreation over a tombstone head is not a creation:
        // total_count counts tombstone heads, so the recorded deletion already
        // accounts for the object, and clean_count was bumped by the object_state
        // branch above
        pg.clean_count++;
        pg.total_count++;
    }
    if (op_data->object_state)
    {
        {
            int recovery_type = op_data->object_state->state & (OBJ_DEGRADED|OBJ_INCOMPLETE) ? 0 : 1;
            recovery_stat[recovery_type].count++;
            if (!recovery_stat[recovery_type].count) // wrapped
            {
                memset(&recovery_print_prev[recovery_type], 0, sizeof(recovery_print_prev[recovery_type]));
                memset(&recovery_stat[recovery_type], 0, sizeof(recovery_stat[recovery_type]));
                recovery_stat[recovery_type].count++;
            }
            for (int role = 0; role < (pg.scheme == POOL_SCHEME_REPLICATED ? 1 : pg.pg_size); role++)
            {
                recovery_stat[recovery_type].bytes += op_data->stripes[role].write_end - op_data->stripes[role].write_start;
            }
            if (!cur_op->tv_end.tv_sec)
            {
                clock_gettime(CLOCK_REALTIME, &cur_op->tv_end);
            }
            uint64_t usec = (
                (cur_op->tv_end.tv_sec - cur_op->tv_begin.tv_sec)*1000000 +
                (cur_op->tv_end.tv_nsec - cur_op->tv_begin.tv_nsec)/1000
            );
            recovery_stat[recovery_type].usec += usec;
        }
        if (immediate_commit == IMMEDIATE_ALL)
        {
            submit_primary_del_subops(cur_op, pg.cur_set.data(), pg.pg_size, op_data->object_state->osd_set);
        }
        deref_object_state(pg, &op_data->object_state, true);
        if (op_data->n_subops > 0)
        {
resume_8:
            op_data->st = 8;
            return;
resume_9:
            if (op_data->errors > 0)
            {
                if (op_data->subops)
                {
                    delete[] op_data->subops;
                    op_data->subops = NULL;
                }
                cur_op->reply.hdr.retval = op_data->errcode;
                goto continue_others;
            }
        }
    }
    cur_op->reply.hdr.retval = cur_op->req.rw.len;
    cur_op->reply.rw.version = op_data->fact_ver;
continue_others:
    osd_op_t *next_op = NULL;
    auto next_it = pg.write_queue.find(op_data->oid);
    // Remove the operation from queue before calling finish_op so it doesn't see the completed operation in queue
    if (next_it != pg.write_queue.end() && next_it->second == cur_op)
    {
        pg.write_queue.erase(next_it++);
        if (next_it != pg.write_queue.end() && next_it->first == op_data->oid)
            next_op = next_it->second;
    }
    // finish_op would invalidate next_it if it cleared pg.write_queue, but it doesn't do that :)
    finish_op(cur_op, cur_op->reply.hdr.retval);
    if (unstable_write_count >= autosync_writes)
    {
        unstable_write_count = 0;
        autosync();
    }
    if (next_op)
    {
        // Continue next operation on the same object
        pg_continue_queued_op(next_op);
    }
}

void osd_t::on_change_pg_history_hook(pool_id_t pool_id, pg_num_t pg_num)
{
    auto pg_it = pgs.find({
        .pool_id = pool_id,
        .pg_num = pg_num,
    });
    if (pg_it == pgs.end())
    {
        return;
    }
    auto & pg = pg_it->second;
    if (pg.epoch > pg.reported_epoch &&
        st_cli->pool_config[pool_id].pg_config[pg_num].epoch >= pg.epoch)
    {
        pg.reported_epoch = st_cli->pool_config[pool_id].pg_config[pg_num].epoch;
        std::vector<object_id> resume_oids;
        for (auto & op: pg.write_queue)
        {
            if (op.second->op_data->st == PG_EPOCH_WAIT_STATE)
            {
                // Run separately to prevent side effects
                resume_oids.push_back(op.first);
            }
        }
        for (auto & oid: resume_oids)
        {
            auto pg_it = pgs.find({
                .pool_id = pool_id,
                .pg_num = pg_num,
            });
            if (pg_it != pgs.end())
            {
                auto & pg = pg_it->second;
                auto op_it = pg.write_queue.find(oid);
                if (op_it != pg.write_queue.end() &&
                    op_it->second->op_data->st == PG_EPOCH_WAIT_STATE)
                {
                    pg_continue_queued_op(op_it->second);
                }
            }
        }
        pg_it = pgs.find({ .pool_id = pool_id, .pg_num = pg_num });
        if (pg_it != pgs.end() && pg_it->second.flush_batch && !pg_it->second.flush_batch->flush_ops)
        {
            // A flush batch waits for the epoch too, and holds a repeer or a stop like a write
            if (pg_it->second.state & PG_ACTIVE)
                submit_flush_batch(pg_it->second);
            else
            {
                delete pg_it->second.flush_batch;
                pg_it->second.flush_batch = NULL;
                continue_pg(pg_it->second);
            }
        }
    }
}

bool osd_t::remember_unstable_write(osd_op_t *cur_op, pg_t & pg, pg_osd_set_t & loc_set, int base_state)
{
    osd_primary_op_data_t *op_data = cur_op->op_data;
    if (op_data->st == base_state)
    {
        goto resume_6;
    }
    else if (op_data->st == base_state+1)
    {
        goto resume_7;
    }
    assert(pg.state & PG_ACTIVE);
    if (immediate_commit == IMMEDIATE_ALL)
    {
immediate:
        if (pg.scheme != POOL_SCHEME_REPLICATED)
        {
            // Send STABILIZE ops immediately
            op_data->unstable_write_osds = new std::vector<unstable_osd_num_t>();
            op_data->unstable_writes = new obj_ver_id[loc_set.size()];
            {
                int last_start = 0;
                for (auto & chunk: loc_set)
                {
                    op_data->unstable_writes[last_start] = (obj_ver_id){
                        .oid = {
                            .inode = op_data->oid.inode,
                            .stripe = op_data->oid.stripe | chunk.role,
                        },
                        .version = op_data->fact_ver,
                    };
                    op_data->unstable_write_osds->push_back((unstable_osd_num_t){
                        .osd_num = chunk.osd_num,
                        .start = last_start,
                        .len = 1,
                    });
                    last_start++;
                }
            }
            submit_primary_stab_subops(cur_op);
resume_6:
            if (op_data->n_subops > 0)
            {
                op_data->st = base_state;
                return false;
            }
resume_7:
            // Ignore STABILIZE errors - submit_primary_subops will repeer the PG if it fails
            // FIXME: Free those in the destructor?
            delete op_data->unstable_write_osds;
            delete[] op_data->unstable_writes;
            op_data->unstable_writes = NULL;
            op_data->unstable_write_osds = NULL;
        }
    }
    else if (immediate_commit == IMMEDIATE_SMALL)
    {
        int stripe_count = (pg.scheme == POOL_SCHEME_REPLICATED ? 1 : pg.pg_size);
        for (int role = 0; role < stripe_count; role++)
        {
            if (op_data->stripes[role].write_start == 0 &&
                op_data->stripes[role].write_end == bs_block_size)
            {
                // Big write. Treat write as unsynced
                goto lazy;
            }
        }
        goto immediate;
    }
    else
    {
lazy:
        unstable_write_count++;
        if (pg.scheme != POOL_SCHEME_REPLICATED)
        {
            // Remember version as unstable for EC/XOR
            for (auto & chunk: loc_set)
            {
                this->dirty_osds.insert(chunk.osd_num);
                this->unstable_writes[(osd_object_id_t){
                    .osd_num = chunk.osd_num,
                    .oid = {
                        .inode = op_data->oid.inode,
                        .stripe = op_data->oid.stripe | chunk.role,
                    },
                }] = op_data->fact_ver;
            }
        }
        else
        {
            // Only remember to sync OSDs for replicated pools
            for (auto & chunk: loc_set)
            {
                this->dirty_osds.insert(chunk.osd_num);
            }
        }
        // Remember PG as dirty to drop the connection when PG goes offline
        // (this is required because of the "lazy sync")
        auto cl_it = msgr.clients.find(cur_op->client_id);
        if (cl_it != msgr.clients.end())
        {
            cl_it->second->dirty_pgs.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
        }
        dirty_pgs.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
    }
    return true;
}
