// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "osd_primary.h"
#include "allocator.h"

// read: read directly or read paired stripe(s), reconstruct, return
// write: read paired stripe(s), reconstruct, modify, calculate parity, write
//
// nuance: take care to read the same version from paired stripes!
// to do so, we remember "last readable" version until a write request completes
// and we postpone other write requests to the same stripe until completion of previous ones
//
// sync: sync peers, get unstable versions, stabilize them

bool osd_t::prepare_primary_rw(osd_op_t *cur_op)
{
    // PG number is calculated from the offset
    // Our EC scheme stores data in fixed chunks equal to (K*block size)
    // K = (pg_size-parity_chunks) in case of EC/XOR, or 1 for replicated pools
    pool_id_t pool_id = INODE_POOL(cur_op->req.rw.inode);
    // Note: We read pool config here, so we must NOT change it when PGs are active
    auto pool_cfg_it = st_cli->pool_config.find(pool_id);
    if (pool_cfg_it == st_cli->pool_config.end())
    {
        // Pool config is not loaded yet
        finish_op(cur_op, -EPIPE);
        return false;
    }
    auto & pool_cfg = pool_cfg_it->second;
    uint64_t pg_data_size = (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 1 : pool_cfg.pg_size-pool_cfg.parity_chunks);
    uint64_t pg_block_size = bs_block_size * pg_data_size;
    object_id oid = {
        .inode = cur_op->req.rw.inode,
        // oid.stripe = starting offset of the parity stripe
        .stripe = (cur_op->req.rw.offset/pg_block_size)*pg_block_size,
    };
    auto pg_count = pool_cfg.applied_pg_count;
    if (!pg_count)
    {
        // Pool config is not loaded yet
        finish_op(cur_op, -EPIPE);
        return false;
    }
    pg_num_t pg_num = (oid.stripe/pool_cfg.applied_pg_stripe_size) % pg_count + 1; // like map_to_pg()
    auto pg_it = pgs.find({ .pool_id = pool_id, .pg_num = pg_num });
    if (pg_it == pgs.end() || pg_it->second.state == PG_OFFLINE)
    {
        // Check for a local replicated read from secondary OSD
        auto lock_it = cur_op->req.hdr.opcode == OSD_OP_READ && pool_cfg.scheme == POOL_SCHEME_REPLICATED
            ? pg_locks.find({ .pool_id = pool_id, .pg_num = pg_num })
            : pg_locks.end();
        if (lock_it == pg_locks.end() || lock_it->second.state != PG_ACTIVE && lock_it->second.state != (PG_ACTIVE|PG_LEFT_ON_DEAD))
        {
            // FIXME: Change EPIPE to something else
            finish_op(cur_op, -EPIPE);
            return false;
        }
    }
    else if (!(pg_it->second.state & PG_ACTIVE))
    {
        // This OSD is not primary for this PG or the PG is inactive
        // FIXME: Allow reads from PGs degraded under pg_minsize, but don't allow writes
        finish_op(cur_op, -EPIPE);
        return false;
    }
    // Check against the stripe start: offset+len and stripe+pg_block_size can
    // both wrap around for offsets near UINT64_MAX
    uint64_t rel_offset = cur_op->req.rw.offset - oid.stripe;
    if (rel_offset >= pg_block_size || cur_op->req.rw.len > pg_block_size - rel_offset ||
        (cur_op->req.rw.offset % bs_bitmap_granularity) != 0 ||
        (cur_op->req.rw.len % bs_bitmap_granularity) != 0)
    {
        finish_op(cur_op, -EINVAL);
        return false;
    }
    if (use_perms && cur_op->client_id != SELF_CLIENT)
    {
        osd_client_t *cl = msgr.clients.at(cur_op->client_id);
        if (cl->hs_result.peer_is_osd)
        {
            // OSDs are not allowed to execute "primary" operations
            finish_op(cur_op, -EPERM);
            return false;
        }
        if (!cl->hs_result.peer_is_admin &&
            (!cl->user_info || !st_cli->check_image_perm(cl->user_info, cur_op->req.rw.inode, (cur_op->req.hdr.opcode != OSD_OP_READ))))
        {
            finish_op(cur_op, -EPERM);
            return false;
        }
    }
    int stripe_count = (cur_op->req.hdr.opcode == OSD_OP_SCRUB ? 0 :
        (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 1 : pg_it->second.pg_size));
    int chain_size = 0;
    int chain_info_len = 0;
    if (cur_op->req.hdr.opcode == OSD_OP_READ && cur_op->req.rw.meta_revision > 0)
    {
        // Chained read
        // FIXME: Introduce an explicit opcode for chained reads
        auto inode_it = st_cli->inode_config.find(cur_op->req.rw.inode);
        if (inode_it == st_cli->inode_config.end() ||
            inode_it->second.mod_revision != cur_op->req.rw.meta_revision)
        {
            // Client view of the metadata differs from OSD's view
            // Operation can't be completed correctly, client should retry later
            // An inode the OSD has never heard of is the same situation, and the read
            // arrives from the network, so it cannot be assumed to name a known one
            finish_op(cur_op, -EPIPE);
            return false;
        }
        // Find parents from the same pool. Optimized reads only work within pools
        while (inode_it != st_cli->inode_config.end() &&
            inode_it->second.parent_id &&
            INODE_POOL(inode_it->second.parent_id) == pool_cfg.id)
        {
            // Check for loops - FIXME check it in etcd_state_client
            if (inode_it->second.parent_id == cur_op->req.rw.inode ||
                inode_it->second.parent_id == inode_it->second.num ||
                chain_size > st_cli->inode_config.size() ||
                chain_size > UINT32_MAX)
            {
                printf("Inode %ju from pool %u has too many parents, returning EINVAL in response to read\n",
                    INODE_NO_POOL(cur_op->req.rw.inode), INODE_POOL(cur_op->req.rw.inode));
                finish_op(cur_op, -EINVAL);
                return false;
            }
            chain_size++;
            inode_it = st_cli->inode_config.find(inode_it->second.parent_id);
        }
        if (chain_size)
        {
            // Add the original inode
            chain_size++;
            chain_info_len = (cur_op->req.rw.flags & OSD_OP_RETURN_CHAIN
                ? osd_op_rw_t::chain_info_bytes(chain_size) * (cur_op->req.rw.len / bs_bitmap_granularity)
                : 0);
        }
    }
    uint64_t carve_pg_size = pg_it == pgs.end() ? 0 : pg_it->second.pg_size;
    osd_primary_op_data_t *op_data = (osd_primary_op_data_t*)calloc_or_die(
        // Allocate:
        // - op_data
        1, sizeof(osd_primary_op_data_t) +
        // - stripes
        stripe_count * sizeof(osd_rmw_stripe_t) +
        chain_size * (
            // - copy of the chain
            sizeof(inode_t) +
            // - object states for every chain item
            sizeof(void*) +
            // - bitmap buffers for chained read
            stripe_count * clean_entry_bitmap_size +
            // - 'missing' flags for chained reads
            (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 0 : carve_pg_size)
        )
    );
    void *data_buf = (uint8_t*)op_data + sizeof(osd_primary_op_data_t);
    op_data->pg_num = pg_num;
    op_data->pg = pg_it == pgs.end() ? NULL : &pg_it->second;
    op_data->oid = oid;
    op_data->stripes = (osd_rmw_stripe_t*)data_buf;
    op_data->stripe_count = stripe_count;
    op_data->chain_info = NULL;
    data_buf = (uint8_t*)data_buf + sizeof(osd_rmw_stripe_t) * stripe_count;
    cur_op->op_data = op_data;
    if (cur_op->req.hdr.opcode != OSD_OP_SCRUB)
    {
        split_stripes(pg_data_size, bs_block_size, (uint32_t)(cur_op->req.rw.offset - oid.stripe), cur_op->req.rw.len, op_data->stripes);
        // Resulting bitmaps have to survive op_data and be freed with the op itself
        assert(!cur_op->bitmap_buf);
        cur_op->bitmap_buf = (uint8_t*)calloc_or_die(1, clean_entry_bitmap_size*stripe_count + chain_info_len);
        uint8_t *buf = cur_op->bitmap_buf;
        for (int i = 0; i < stripe_count; i++)
        {
            op_data->stripes[i].bmp_buf = buf;
            buf += clean_entry_bitmap_size;
            if (i == pg_data_size-1 && chain_info_len)
            {
                op_data->chain_info = buf;
                buf += chain_info_len;
            }
        }
    }
    op_data->chain_size = chain_size;
    if (chain_size > 0)
    {
        op_data->read_chain = (inode_t*)data_buf;
        data_buf = (uint8_t*)data_buf + sizeof(inode_t) * chain_size;
        op_data->chain_states = (pg_osd_set_state_t**)data_buf;
        data_buf = (uint8_t*)data_buf + sizeof(pg_osd_set_state_t*) * chain_size;
        op_data->snapshot_bitmaps = data_buf;
        data_buf = (uint8_t*)data_buf + chain_size * stripe_count * clean_entry_bitmap_size;
        op_data->missing_flags = (uint8_t*)data_buf;
        data_buf = (uint8_t*)data_buf + chain_size * (pool_cfg.scheme == POOL_SCHEME_REPLICATED ? 0 : pg_it->second.pg_size);
        // Copy chain
        int chain_num = 0;
        op_data->read_chain[chain_num] = cur_op->req.rw.inode;
        op_data->chain_states[chain_num] = NULL;
        chain_num++;
        auto inode_it = st_cli->inode_config.find(cur_op->req.rw.inode);
        while (inode_it != st_cli->inode_config.end() && inode_it->second.parent_id &&
            INODE_POOL(inode_it->second.parent_id) == pool_cfg.id &&
            // Check for loops
            inode_it->second.parent_id != cur_op->req.rw.inode)
        {
            op_data->read_chain[chain_num] = inode_it->second.parent_id;
            op_data->chain_states[chain_num] = NULL;
            inode_it = st_cli->inode_config.find(inode_it->second.parent_id);
            chain_num++;
        }
    }
    if (op_data->pg)
    {
        op_data->pg->inflight++;
    }
    return true;
}

osd_num_t* osd_t::get_object_osd_set(pg_t &pg, object_id &oid, pg_osd_set_state_t **object_state)
{
    if (!(pg.state & (PG_HAS_INCOMPLETE | PG_HAS_DEGRADED | PG_HAS_MISPLACED | PG_HAS_INCONSISTENT | PG_HAS_TOMB)))
    {
        *object_state = NULL;
        return pg.cur_set.data();
    }
    auto st_it = pg.inconsistent_objects.find(oid);
    if (st_it != pg.inconsistent_objects.end())
    {
        *object_state = st_it->second;
        return st_it->second->read_target.data();
    }
    st_it = pg.incomplete_objects.find(oid);
    if (st_it != pg.incomplete_objects.end())
    {
        *object_state = st_it->second;
        return st_it->second->read_target.data();
    }
    st_it = pg.degraded_objects.find(oid);
    if (st_it != pg.degraded_objects.end())
    {
        *object_state = st_it->second;
        return st_it->second->read_target.data();
    }
    st_it = pg.misplaced_objects.find(oid);
    if (st_it != pg.misplaced_objects.end())
    {
        *object_state = st_it->second;
        return st_it->second->read_target.data();
    }
    st_it = pg.tomb_objects.find(oid);
    if (st_it != pg.tomb_objects.end())
    {
        *object_state = st_it->second;
        return st_it->second->read_target.data();
    }
    *object_state = NULL;
    return pg.cur_set.data();
}

// Finish a read and continue the operation queued behind it. A read that hit a
// raw ENOENT from a racing write/delete joins the write_queue and keeps its
// entry as the queue head while it retries, so its finish must drain the queue
// the same way a write or a delete does
void osd_t::finish_read_op(osd_op_t *cur_op, int64_t retval)
{
    osd_primary_op_data_t *op_data = cur_op->op_data;
    osd_op_t *next_op = NULL;
    if (op_data && op_data->pg && op_data->object_state)
    {
        // Release the pin taken at resume_0
        deref_object_state(*op_data->pg, &op_data->object_state, true);
    }
    if (op_data && op_data->pg)
    {
        auto next_it = op_data->pg->write_queue.find(op_data->oid);
        if (next_it != op_data->pg->write_queue.end() && next_it->second == cur_op)
        {
            op_data->pg->write_queue.erase(next_it++);
            if (next_it != op_data->pg->write_queue.end() && next_it->first == op_data->oid)
                next_op = next_it->second;
        }
    }
    finish_op(cur_op, retval);
    if (next_op)
        pg_continue_queued_op(next_op);
}

void osd_t::continue_primary_read(osd_op_t *cur_op)
{
    if (!cur_op->op_data && !prepare_primary_rw(cur_op))
    {
        return;
    }
    osd_primary_op_data_t *op_data = cur_op->op_data;
    pg_t *pg = op_data->pg;
    if (op_data->chain_size)
    {
        continue_chained_read(cur_op);
        return;
    }
    if (op_data->st == 1)
        goto resume_1;
    else if (op_data->st == 2)
        goto resume_2;
    else if (op_data->st == 3)
        goto resume_3;
resume_0:
    cur_op->reply.rw.bitmap_len = 0;
    {
        // OP_DATA_DEGRADED may be left from a previous degraded attempt, and
        // OP_DATA_ENOENT_OK is decided again below from the current object state
        op_data->flags &= ~(uint32_t)(OP_DATA_DEGRADED | OP_DATA_ENOENT_OK);
        // Counters of the previous attempt must not leak into the retry verdict
        op_data->done = op_data->errors = op_data->drops = op_data->errcode = 0;
        op_data->fact_ver = 0;
        if (cur_op->req.rw.len == 0)
        {
            // len=0 => bitmap read
            for (int role = 0; role < (pg ? pg->pg_data_size : 1); role++)
            {
                op_data->stripes[role].read_start = 0;
                op_data->stripes[role].read_end = UINT32_MAX;
            }
        }
        else
        {
            for (int role = 0; role < (pg ? pg->pg_data_size : 1); role++)
            {
                op_data->stripes[role].read_start = op_data->stripes[role].req_start;
                op_data->stripes[role].read_end = op_data->stripes[role].req_end;
            }
        }
        // Determine version
        if (pg)
        {
            auto vo_it = pg->ver_override.find(op_data->oid);
            op_data->target_ver = vo_it != pg->ver_override.end() ? vo_it->second : UINT64_MAX;
            // The state entry may be unregistered and freed while our legs are
            // in flight (a cleanup or recovery completing), so pin it
            pg_osd_set_state_t *old_state = op_data->object_state;
            op_data->prev_set = get_object_osd_set(*pg, op_data->oid, &op_data->object_state);
            if (op_data->object_state != old_state)
            {
                if (old_state)
                    deref_object_state(*pg, &old_state, true);
                if (op_data->object_state)
                    op_data->object_state->ref_count++;
            }
        }
        else
        {
            op_data->target_ver = UINT64_MAX;
            op_data->prev_set = &this->osd_num;
        }
        if (!op_data->object_state)
        {
            op_data->flags |= OP_DATA_ENOENT_OK;
        }
        if (op_data->object_state && (op_data->object_state->state & OBJ_TOMB))
        {
            // Tombstone - reply with zeros
            assert(!cur_op->buf);
            cur_op->buf = alloc_read_buffer(op_data->stripes, pg ? pg->pg_data_size : 1, 0);
            for (int role = 0; role < op_data->stripe_count; role++)
            {
                osd_rmw_stripe_t *st = &op_data->stripes[role];
                if (st->read_buf && st->read_start < st->read_end)
                    memset(st->read_buf, 0, st->read_end - st->read_start);
            }
            op_data->fact_ver = 0;
            cur_op->reply.rw.version = 0;
            cur_op->reply.rw.bitmap_len = (pg ? pg->pg_data_size : 1) * clean_entry_bitmap_size;
            cur_op->bitmap = op_data->stripes[0].bmp_buf;
            cur_op->iov.push_back(cur_op->buf, cur_op->req.rw.len);
            finish_read_op(cur_op, cur_op->req.rw.len);
            return;
        }
        else if (!pg || pg->state == PG_ACTIVE || pg->scheme == POOL_SCHEME_REPLICATED)
        {
            // Fast happy-path
            if (pg && pg->scheme == POOL_SCHEME_REPLICATED &&
                op_data->object_state && (op_data->object_state->state & OBJ_INCOMPLETE))
            {
                finish_read_op(cur_op, -EIO);
                return;
            }
            assert(!cur_op->buf);
            cur_op->buf = alloc_read_buffer(op_data->stripes, pg ? pg->pg_data_size : 1, 0);
            submit_primary_subops(SUBMIT_RMW_READ, op_data->target_ver, op_data->prev_set, cur_op);
        }
        else
        {
            if (extend_missing_stripes(op_data->stripes, op_data->prev_set, pg->pg_data_size, pg->pg_size) < 0)
            {
                finish_read_op(cur_op, -EIO);
                return;
            }
            // Submit reads
            op_data->flags |= OP_DATA_DEGRADED;
            assert(!cur_op->buf);
            cur_op->buf = alloc_read_buffer(op_data->stripes, pg->pg_size, 0);
            submit_primary_subops(SUBMIT_RMW_READ, op_data->target_ver, op_data->prev_set, cur_op);
        }
    }
resume_1:
    if (op_data->n_subops > 0)
    {
        op_data->st = 1;
        return;
    }
resume_2:
    if (op_data->errors > 0)
    {
        if (pg && !(pg->state & PG_ACTIVE))
        {
            // The PG stopped under the read: peering rebuilds the object states, so
            // don't judge the copies by the stale ones. The client repeats the read
            finish_read_op(cur_op, -EPIPE);
            return;
        }
        if (pg && (op_data->errcode == -EIO || op_data->errcode == -EDOM))
        {
            // A raw -ENOENT behind the -EIO means a copy was removed while the read
            // was in flight - a delete or a cleanup beat it. A read racing a delete
            // legally sees both "before" and "after", so this is not corruption: join
            // the write_queue behind the running write/delete to this object and
            // retry when it's done. The queue holds the in-flight head operation, so
            // a queue entry that isn't this read is exactly "an op is running here"
            int enoent = 0;
            for (int role = 0; role < op_data->stripe_count; role++)
            {
                if (op_data->stripes[role].not_exists)
                {
                    enoent = 1;
                    break;
                }
            }
            auto wq_it = pg->write_queue.find(op_data->oid);
            if (enoent && wq_it != pg->write_queue.end() && wq_it->second != cur_op)
            {
                free(cur_op->buf);
                cur_op->buf = NULL;
                // Retry in resume_3 after waiting
                op_data->st = 3;
                pg->write_queue.emplace(op_data->oid, cur_op);
                return;
            }
            // I/O or checksum error. We hold the state pinned, so the swap may
            // transfer the pin to the new state directly
            pg_osd_set_state_t *prev_state = op_data->object_state;
            op_data->object_state = mark_object_corrupted(*pg, op_data->oid, op_data->object_state, op_data->stripes, true);
            if (op_data->object_state != prev_state)
            {
                free(cur_op->buf);
                cur_op->buf = NULL;
                // Retry
                goto resume_3;
            }
        }
        finish_read_op(cur_op, op_data->errcode);
        return;
    }
    cur_op->reply.rw.version = op_data->fact_ver;
    cur_op->reply.rw.bitmap_len = (pg ? pg->pg_data_size : 1) * clean_entry_bitmap_size;
    cur_op->bitmap = op_data->stripes[0].bmp_buf;
    if (op_data->flags & OP_DATA_DEGRADED)
    {
        // Reconstruct missing stripes
        osd_rmw_stripe_t *stripes = op_data->stripes;
        if (pg->scheme == POOL_SCHEME_XOR)
        {
            reconstruct_stripes_xor(stripes, pg->pg_size, clean_entry_bitmap_size);
        }
        else if (pg->scheme == POOL_SCHEME_EC)
        {
            reconstruct_stripes_ec(stripes, pg->pg_size, pg->pg_data_size, clean_entry_bitmap_size);
        }
        for (int role = 0; role < pg->pg_size; role++)
        {
            if (stripes[role].req_end != 0)
            {
                // Send buffer in parts to avoid copying
                cur_op->iov.push_back(
                    (uint8_t*)stripes[role].read_buf + (stripes[role].req_start - stripes[role].read_start),
                    stripes[role].req_end - stripes[role].req_start
                );
            }
        }
    }
    else
    {
        cur_op->iov.push_back(cur_op->buf, cur_op->req.rw.len);
    }
    finish_read_op(cur_op, cur_op->req.rw.len);
    return;
resume_3:
    // Reset stripes except req_start/req_end, bmp_buf and roles (from prepare_primary_rw)
    for (int role = 0; role < op_data->stripe_count; role++)
    {
        osd_rmw_stripe_t *st = &op_data->stripes[role];
        st->read_buf = st->write_buf = NULL;
        st->read_start = st->read_end = st->write_start = st->write_end = 0;
        st->missing = st->read_error = st->not_exists = false;
    }
    goto resume_0;
}

pg_osd_set_state_t *osd_t::mark_object(pg_t & pg, object_id oid, pg_osd_set_state_t *prev_object_state, bool ref,
    std::function<int(pg_osd_set_t & new_set)> calc_set)
{
    pg_osd_set_state_t *object_state = NULL;
    get_object_osd_set(pg, oid, &object_state);
    if (prev_object_state != object_state)
    {
        // Object state changed in between by a parallel I/O operation, skip marking as failed
        if (ref)
        {
            deref_object_state(pg, &prev_object_state, ref);
            if (object_state)
                object_state->ref_count++;
        }
        return object_state;
    }
    pg_osd_set_t new_set;
    if (object_state)
    {
        new_set = object_state->osd_set;
    }
    else
    {
        for (int i = 0; i < pg.cur_set.size(); i++)
        {
            if (!pg.cur_set[i])
            {
                // A hole in cur_set is an absent OSD, not a copy: counting it as one
                // would mask degradation and leave a corrupted object in no state map
                continue;
            }
            new_set.push_back((pg_obj_loc_t){
                .role = (pg.scheme == POOL_SCHEME_REPLICATED ? 0 : (uint64_t)i),
                .osd_num = pg.cur_set[i],
            });
        }
    }
    int changes = calc_set(new_set);
    if (!changes)
    {
        // No chunks newly marked as corrupted - object is already marked or moved
        return object_state;
    }
    int old_pg_state = pg.state;
    pg_osd_set_state_t *old_state = object_state;
    if (object_state)
    {
        remove_object_from_state(oid, &object_state, pg, false);
    }
    // Insert object into the new state and retry
    object_state = add_object_to_set(pg, oid, new_set, old_pg_state, 2);
    // NULL means the object became clean
    if (ref && object_state)
    {
        object_state->ref_count++;
    }
    // Free the old state only now: callers detect the swap by comparing pointers,
    // and a new state allocated at the freed address would look like no change
    deref_object_state(pg, &old_state, ref);
    return object_state;
}

pg_osd_set_state_t *osd_t::mark_object_corrupted(pg_t & pg, object_id oid,
    pg_osd_set_state_t *prev_object_state, osd_rmw_stripe_t *stripes, bool ref)
{
    return mark_object(pg, oid, prev_object_state, ref, [stripes](pg_osd_set_t & new_set)
    {
        // Mark object chunk(s) as corrupted
        int changes = 0;
        for (auto chunk_it = new_set.begin(); chunk_it != new_set.end(); )
        {
            auto & chunk = *chunk_it;
            if (stripes[chunk.role].osd_num == chunk.osd_num)
            {
                if (stripes[chunk.role].not_exists)
                {
                    changes++;
                    new_set.erase(chunk_it, chunk_it+1);
                    continue;
                }
                if (stripes[chunk.role].read_error && chunk.loc_bad != LOC_CORRUPTED)
                {
                    changes++;
                    chunk.loc_bad = LOC_CORRUPTED;
                }
                else if (!stripes[chunk.role].read_error &&
                    stripes[chunk.role].read_end > 0 && !stripes[chunk.role].missing &&
                    (chunk.loc_bad & LOC_CORRUPTED))
                {
                    changes++;
                    chunk.loc_bad &= ~LOC_CORRUPTED;
                }
            }
            chunk_it++;
        }
        return changes;
    });
}

// Mark the object as partially updated (probably due to a ENOSPC)
pg_osd_set_state_t *osd_t::mark_partial_write(pg_t & pg, osd_op_t *cur_op)
{
    osd_primary_op_data_t *op_data = cur_op->op_data;
    return mark_object(pg, op_data->oid, op_data->object_state, true, [&](pg_osd_set_t & new_set)
    {
        // Mark object chunk(s) as outdated
        int changes = 0;
        bool full = op_data->stripes[0].write_end - op_data->stripes[0].write_start == bs_block_size;
        uint32_t cured = full ? LOC_OUTDATED|LOC_CORRUPTED|LOC_INCONSISTENT : LOC_OUTDATED;
        for (auto & chunk: new_set)
        {
            bool success = false;
            for (int i = 0; i < op_data->n_subops; i++)
            {
                if (op_data->subops[i].osd_num == chunk.osd_num &&
                    op_data->subops[i].reply.hdr.retval == op_data->subops[i].req.sec_rw.len)
                {
                    success = true;
                    break;
                }
            }
            if (!success && !(chunk.loc_bad & LOC_OUTDATED))
            {
                changes++;
                chunk.loc_bad = LOC_OUTDATED;
            }
            else if (success && (chunk.loc_bad & cured))
            {
                changes++;
                chunk.loc_bad &= ~cured;
            }
        }
        // Add OSDs which took the new version, but weren't in the set (new locations of a misplaced object)
        for (int i = 0; i < op_data->n_subops; i++)
        {
            if (op_data->subops[i].reply.hdr.retval != op_data->subops[i].req.sec_rw.len)
            {
                continue;
            }
            bool found = false;
            for (auto & chunk: new_set)
            {
                if (chunk.osd_num == op_data->subops[i].osd_num)
                {
                    found = true;
                    break;
                }
            }
            if (!found)
            {
                changes++;
                new_set.push_back((pg_obj_loc_t){
                    .role = 0,
                    .osd_num = op_data->subops[i].osd_num,
                    .loc_bad = 0,
                });
            }
        }
        return changes;
    });
}

pg_osd_set_state_t* osd_t::add_object_to_set(pg_t & pg, const object_id oid, const pg_osd_set_t & osd_set,
    uint64_t old_pg_state, int log_at_level)
{
    // Object state will be calculated from <osd_set>
    uint64_t has_roles = 0, n_roles = 0, n_copies = 0, n_invalid = 0, n_outdated = 0,
        n_misplaced = 0, n_corrupted = 0, n_inconsistent = 0;
    for (auto & chunk: osd_set)
    {
        if (chunk.role >= (pg.scheme == POOL_SCHEME_REPLICATED ? 1 : pg.pg_size))
        {
            n_invalid++;
        }
        else if (chunk.loc_bad & LOC_OUTDATED)
        {
            n_outdated++;
        }
        else
        {
            if (chunk.loc_bad & LOC_INCONSISTENT)
            {
                n_inconsistent++;
            }
            if (chunk.loc_bad & LOC_CORRUPTED)
            {
                n_corrupted++;
            }
            else if (pg.scheme == POOL_SCHEME_REPLICATED)
            {
                n_roles = 1;
                int i;
                for (i = 0; i < pg.cur_set.size() && pg.cur_set[i] != chunk.osd_num; i++) {}
                if (i == pg.cur_set.size())
                {
                    n_misplaced++;
                }
            }
            else
            {
                if (!(has_roles & ((uint64_t)1 << chunk.role)))
                {
                    n_roles++;
                    has_roles |= ((uint64_t)1 << chunk.role);
                }
                if (pg.cur_set[chunk.role] != chunk.osd_num)
                {
                    n_misplaced++;
                }
            }
            n_copies++;
        }
    }
    uint64_t obj_state = 0;
    int pg_state_bits = 0;
    if (n_corrupted > 0)
    {
        this->corrupted_objects++;
        pg.corrupted_count++;
        obj_state |= OBJ_CORRUPTED;
        pg_state_bits |= PG_HAS_CORRUPTED;
    }
    if (n_invalid > 0 || n_inconsistent > 0)
    {
        this->inconsistent_objects++;
        obj_state |= OBJ_INCONSISTENT;
        pg_state_bits |= PG_HAS_INCONSISTENT;
    }
    else if (n_roles < pg.pg_data_size)
    {
        this->incomplete_objects++;
        obj_state |= OBJ_INCOMPLETE;
        pg_state_bits |= PG_HAS_INCOMPLETE;
    }
    else if ((pg.scheme == POOL_SCHEME_REPLICATED ? (n_copies - n_corrupted) : n_roles) < pg.pg_cursize)
    {
        this->degraded_objects++;
        obj_state |= OBJ_DEGRADED;
        pg_state_bits |= PG_HAS_DEGRADED;
    }
    else if (n_misplaced > 0 || n_outdated > 0)
    {
        this->misplaced_objects++;
        obj_state |= OBJ_MISPLACED;
        pg_state_bits |= PG_HAS_MISPLACED;
    }
    if (this->log_level >= log_at_level)
    {
        printf("Marking object %jx:%jx ", oid.inode, oid.stripe);
        for (int i = 0, j = 0; i < object_state_bit_count; i++)
        {
            if ((obj_state & object_state_bits[i]) || object_state_bits[i] == 0 && obj_state == 0)
            {
                printf((j++) ? "+%s" : "%s", object_state_names[i]);
            }
        }
        if (pg.scheme == POOL_SCHEME_REPLICATED)
        {
            printf(": %ju copies available", n_copies);
        }
        else
        {
            printf(": %ju parts / %ju copies available", n_roles, n_copies);
        }
        if (n_invalid > 0)
        {
            printf(", %ju invalid", n_invalid);
        }
        if (n_outdated > 0)
        {
            printf(", %ju outdated", n_outdated);
        }
        if (n_misplaced > 0)
        {
            printf(", %ju misplaced", n_misplaced);
        }
        if (n_corrupted > 0)
        {
            printf(", %ju corrupted", n_corrupted);
        }
        if (n_inconsistent > 0)
        {
            printf(", %ju inconsistent", n_inconsistent);
        }
        printf("\n");
    }
    pg.state |= pg_state_bits;
    if (pg.state != old_pg_state)
    {
        report_pg_state(pg);
        if ((pg.state & (PG_HAS_DEGRADED | PG_HAS_MISPLACED)) !=
            (old_pg_state & (PG_HAS_DEGRADED | PG_HAS_MISPLACED)))
        {
            peering_state = peering_state | OSD_RECOVERING;
            if ((pg.state & PG_HAS_DEGRADED) != (old_pg_state & PG_HAS_DEGRADED))
            {
                // Restart recovery from degraded objects
                recovery_pick = 0;
                recovery_last_pg[OSD_REC_DEGRADED] = {};
                recovery_last_oid[OSD_REC_DEGRADED] = {};
            }
            ringloop->wakeup();
        }
    }
    if (!obj_state)
    {
        // Object is clean
        return NULL;
    }
    // Insert object into the new state and retry
    return pg.add_object_to_state(oid, obj_state, osd_set);
}

// Decrement pg_osd_set_state_t's object_count and change PG state accordingly
bool osd_t::remove_object_from_state(object_id & oid, pg_osd_set_state_t **object_state, pg_t & pg,
    bool report)
{
    if (!*object_state)
    {
        return false;
    }
    pg_osd_set_state_t *recheck_state = NULL;
    get_object_osd_set(pg, oid, &recheck_state);
    if (recheck_state != *object_state)
    {
        if (recheck_state)
            recheck_state->ref_count++;
        deref_object_state(pg, object_state, true);
        *object_state = recheck_state;
        return false;
    }
    bool changed = false;
    bool erased = false;
    auto unlink_map = [&](btree::btree_map<object_id, pg_osd_set_state_t*> & m,
        uint64_t *osd_counter, uint64_t pg_bit, bool misplaced_cond)
    {
        auto it = m.find(oid);
        if (it == m.end() || it->second != *object_state)
        {
            return;
        }
        m.erase(it);
        (*osd_counter)--;
        if (!erased)
            (*object_state)->object_count--;
        erased = true;
        if (!m.size() && !(misplaced_cond && pg.copies_to_delete_after_sync.size()))
        {
            pg.state = pg.state & ~pg_bit;
            changed = true;
        }
    };
    if ((*object_state)->state & OBJ_CORRUPTED)
    {
        this->corrupted_objects--;
        pg.corrupted_count--;
        if (!pg.corrupted_count)
        {
            pg.state = pg.state & ~PG_HAS_CORRUPTED;
            changed = true;
        }
    }
    if ((*object_state)->state & OBJ_TOMB)
    {
        // Object is not a tombstone anymore so we don't care about its unsynced delete
        pg.unsynced_deletes.erase(oid);
    }
    unlink_map(pg.inconsistent_objects, &inconsistent_objects, PG_HAS_INCONSISTENT, false);
    unlink_map(pg.incomplete_objects, &incomplete_objects, PG_HAS_INCOMPLETE, false);
    unlink_map(pg.degraded_objects, &degraded_objects, PG_HAS_DEGRADED, false);
    unlink_map(pg.misplaced_objects, &misplaced_objects, PG_HAS_MISPLACED, true);
    unlink_map(pg.tomb_objects, &tombstone_objects, PG_HAS_TOMB, false);
    if (!((*object_state)->state & (OBJ_INCONSISTENT | OBJ_INCOMPLETE | OBJ_DEGRADED | OBJ_MISPLACED | OBJ_TOMB)))
    {
        throw std::runtime_error("BUG: Invalid object state: "+std::to_string((*object_state)->state));
    }
    if (!erased)
    {
        // The entry is not registered in any map (a corrupted-only object):
        // it still occupied a slot in the shared state entry
        (*object_state)->object_count--;
    }
    if (changed && immediate_commit != IMMEDIATE_ALL)
    {
        // Trigger double automatic sync after changing PG state when we're running with fsyncs.
        // First autosync commits all written objects and applies copies_to_delete_after_sync;
        // Second autosync commits all deletions run by the first sync.
        // Without it, rebalancing in a cluster without load may result in some small amount of
        // garbage left on "extra" OSDs of the PG, because last deletions are not synced at all.
        // FIXME: 1000% correct way is to switch PG state only after copies_to_delete_after_sync.
        // But it's much more complicated.
        unstable_write_count += autosync_writes;
        autosync_copies_to_delete = 2;
    }
    if (changed && report)
    {
        report_pg_state(pg);
    }
    return changed;
}

void osd_t::deref_object_state(pg_t & pg, pg_osd_set_state_t **object_state, bool deref)
{
    if (*object_state)
    {
        if (deref)
        {
            (*object_state)->ref_count--;
        }
        if (!(*object_state)->object_count && !(*object_state)->ref_count)
        {
            pg.state_dict.erase((*object_state)->osd_set);
            *object_state = NULL;
        }
    }
}

// A SYNC counts every entry of its stabilize snapshot so that deletes of those objects
// wait while it's in flight; counts are removed when it finishes. Entries are keyed by
// object with role bits stripped, so a count is just bumped per entry and released per
// entry over the same array
void osd_t::add_stabilize_refs(obj_ver_id *unstable_writes, int count)
{
    for (int i = 0; i < count; i++)
    {
        stabilize_refs[(object_id){
            .inode = unstable_writes[i].oid.inode,
            .stripe = unstable_writes[i].oid.stripe & ~STRIPE_MASK,
        }].refs++;
    }
}

void osd_t::remove_stabilize_refs(obj_ver_id *unstable_writes, int count)
{
    for (int i = 0; i < count; i++)
    {
        auto it = stabilize_refs.find((object_id){
            .inode = unstable_writes[i].oid.inode,
            .stripe = unstable_writes[i].oid.stripe & ~STRIPE_MASK,
        });
        assert(it != stabilize_refs.end());
        if (--it->second.refs == 0)
        {
            if (it->second.waiting_op)
                delete_wakeups.push_back(it->second.waiting_op);
            stabilize_refs.erase(it);
        }
    }
}

// Version allocation with epoch support for writes and tombstones
void osd_t::alloc_write_ver(pg_t & pg, osd_primary_op_data_t *op_data)
{
    op_data->orig_ver = op_data->fact_ver;
    uint64_t eff_ver = op_data->fact_ver;
    auto dwm = pg.del_version.find(op_data->oid);
    if (dwm != pg.del_version.end() && dwm->second.ver > eff_ver)
        eff_ver = dwm->second.ver;
    if ((eff_ver >> (64-PG_EPOCH_BITS)) < pg.epoch)
    {
        op_data->target_ver = ((uint64_t)pg.epoch << (64-PG_EPOCH_BITS)) | 1;
    }
    else
    {
        if ((eff_ver & (((uint64_t)1 << (64-PG_EPOCH_BITS)) - 1)) == (((uint64_t)1 << (64-PG_EPOCH_BITS)) - 1))
        {
            assert(pg.epoch != (((uint64_t)1 << PG_EPOCH_BITS)-1));
            pg.epoch++;
        }
        op_data->target_ver = eff_ver + 1;
    }
}

// Publish a bumped epoch; true means the op must park on PG_EPOCH_WAIT_STATE
bool osd_t::report_epoch(pg_t & pg)
{
    if (pg.epoch > pg.reported_epoch)
    {
        if (pg.epoch > pg.reporting_epoch)
        {
            // FIXME: We don't have to report all changed PG states here
            this->pg_state_dirty.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
            if (pg.state != PG_ACTIVE)
            {
                // Check that current OSD set is in history and/or add it there
                std::vector<osd_num_t> history_set;
                for (auto peer_osd: pg.cur_set)
                    if (peer_osd != 0)
                        history_set.push_back(peer_osd);
                std::sort(history_set.begin(), history_set.end());
                auto it = std::lower_bound(pg.target_history.begin(), pg.target_history.end(), history_set);
                if (it == pg.target_history.end() || *it != history_set)
                {
                    pg.target_history.insert(it, history_set);
                    // Like in peering: otherwise the PG reconciling loop sees the old history and stops the PG
                    st_cli->pool_config[pg.pool_id].pg_config[pg.pg_num].target_history = pg.target_history;
                }
            }
            pg.reporting_epoch = pg.epoch;
            pg.history_changed = true;
            report_pg_states();
        }
        return pg.epoch > pg.reported_epoch;
    }
    return false;
}
