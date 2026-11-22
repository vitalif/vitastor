// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// Primary deletion machinery: the delete state machine, tombstone record
// registration, phase-2 tombstone cleanup and the delete subop dispatch

#include "osd_primary.h"
#include "allocator.h"
#include "util/small_vector.h"

// Delete supersedes the whole version chain below it. Forget the object in the global
// unstable write set, then wait while some dispatched SYNC still has it in its snapshot.
// Forgotten entries are not restored on a failed delete: failures repeer the PG.
bool osd_t::delete_purge_unstable(osd_op_t *cur_op)
{
    osd_primary_op_data_t *op_data = cur_op->op_data;
    uint64_t base_stripe = op_data->oid.stripe & ~STRIPE_MASK;
    // A delete can't be the head of the write queue without a PG
    pg_t & pg = *op_data->pg;
    for (auto & chunk: pg.cur_loc_set)
    {
        object_id chunk_oid = {
            .inode = op_data->oid.inode,
            .stripe = base_stripe | (pg.scheme != POOL_SCHEME_REPLICATED ? (uint64_t)chunk.role : 0),
        };
        auto it = unstable_writes.find((osd_object_id_t){ .osd_num = chunk.osd_num, .oid = chunk_oid });
        if (it == unstable_writes.end())
            continue;
        unstable_writes.erase(it);
    }
    object_id ref_key = {
        .inode = op_data->oid.inode,
        .stripe = op_data->oid.stripe & ~STRIPE_MASK,
    };
    auto stab_it = stabilize_refs.find(ref_key);
    if (stab_it != stabilize_refs.end())
    {
        // A SYNC may be about to stabilize this object (SEC_STABILIZE can be requeued by the
        // blockstore on EBUSY and overtake SEC_DELETE), so wait until the object leaves the
        // snapshot. Deletes are serialized in write_queue, the wait is bounded
        stab_it->second.waiting_op = cur_op;
        return false;
    }
    return true;
}

// Registers a tombstone on full or partial delete.
// - all_applied means to not scan <subops>
// - known_locs are extra copies the state knew about that are owed a cleanup too
void osd_t::register_tombstone(osd_primary_op_data_t *op_data, pg_t & pg,
    bool all_applied, const pg_osd_set_t *known_locs)
{
    bool rep = pg.scheme == POOL_SCHEME_REPLICATED;
    pg_osd_set_t tomb_set;
    if (all_applied)
    {
        for (auto & loc : pg.cur_loc_set)
            tomb_set.push_back((pg_obj_loc_t){ .role = loc.role, .osd_num = loc.osd_num, .loc_bad = LOC_TOMB });
    }
    else
    {
        // Per-role answer of the record batch: applied copies are records,
        // refused ones left stale data under the record - the cleanup engine
        // erases both under the same tombstone version
        for (int i = 0; i < op_data->n_subops; i++)
        {
            osd_op_t *sub = &op_data->subops[i];
            tomb_set.push_back((pg_obj_loc_t){
                .role = (uint64_t)(rep ? 0 : sub->req.sec_del.oid.stripe & STRIPE_MASK),
                .osd_num = sub->osd_num,
                .loc_bad = sub->reply.hdr.retval >= 0 ? (unsigned)LOC_TOMB : (unsigned)LOC_OUTDATED,
            });
        }
    }
    auto add_outdated = [this, &tomb_set](int role, osd_num_t osd_num)
    {
        for (auto & t : tomb_set)
            if (t.role == (uint64_t)role && t.osd_num == osd_num)
                return;
        tomb_set.push_back((pg_obj_loc_t){ .role = (uint64_t)role, .osd_num = osd_num, .loc_bad = LOC_OUTDATED });
    };
    if (op_data->object_state)
        for (auto & loc : op_data->object_state->osd_set)
            add_outdated(loc.role, loc.osd_num);
    if (known_locs)
        for (auto & loc : *known_locs)
            add_outdated(loc.role, loc.osd_num);
    if (!pg.tomb_objects.count(op_data->oid))
        tombstone_objects++;
    pg.add_object_to_state(op_data->oid, OBJ_TOMB, tomb_set);
    if (immediate_commit != IMMEDIATE_ALL)
    {
        // The tombstone isn't fsynced yet, make pick_next_recovery wait
        // for unsynced_deletes before cleaning it up
        pg.unsynced_deletes[op_data->oid] = ++sync_del_seq;
        dirty_pgs.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
        for (auto & t : tomb_set)
            if (t.osd_num)
                dirty_osds.insert(t.osd_num);
    }
    peering_state = peering_state | OSD_RECOVERING;
    ringloop->wakeup();
}

void osd_t::continue_primary_del(osd_op_t *cur_op)
{
    if (!cur_op->op_data && !prepare_primary_rw(cur_op))
    {
        return;
    }
    osd_primary_op_data_t *op_data = cur_op->op_data;
    auto & pg = *op_data->pg;
    if (op_data->st == 1)      goto resume_1;
    else if (op_data->st == 2) goto resume_2;
    else if (op_data->st == 3) goto resume_3;
    else if (op_data->st == 4) goto resume_4;
    else if (op_data->st == 5) goto resume_5;
    else if (op_data->st == 6) goto resume_6;
    else if (op_data->st == 7) goto resume_7;
    else if (op_data->st == PG_EPOCH_WAIT_STATE) goto resume_10;
    assert(op_data->st == 0);
    if (!check_write_queue(cur_op, pg))
    {
        return;
    }
resume_1:
    // Determine which OSDs contain this object and delete it
    op_data->prev_set = get_object_osd_set(pg, op_data->oid, &op_data->object_state);
    if (op_data->object_state)
    {
        op_data->object_state->ref_count++;
    }
    // Submit 1 read to determine the actual version number. ENOENT is a legal answer:
    // the object may be already deleted (a repeated delete - the client's remedy for a
    // delete that reported left_on_dead). fact_ver 0 then makes the delete a no-op
    // success instead of failing the repeated delete forever
    op_data->flags |= OP_DATA_ENOENT_OK;
    submit_primary_subops(SUBMIT_RMW_READ, UINT64_MAX, op_data->prev_set, cur_op);
    op_data->prev_set = NULL;
resume_2:
    if (op_data->n_subops > 0)
    {
        op_data->st = 2;
        return;
    }
    op_data->flags &= ~OP_DATA_ENOENT_OK;
resume_3:
    if (op_data->errors > 0)
    {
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
    // Delete if not already deleted OR if the object is not present on live
    // members, but the PG is LEFT_ON_DEAD and maybe it's present on dead members
    // which may come back - in this case we should write a tombstone anyway
    if (op_data->fact_ver || (pg.enable_tombstones && (pg.state & PG_LEFT_ON_DEAD)))
    {
        if (pg.enable_tombstones)
        {
            // Tombstone is allocated a version number with epoch, just like any write
            alloc_write_ver(pg, op_data);
            if (report_epoch(pg))
            {
                op_data->st = PG_EPOCH_WAIT_STATE;
                return;
            }
        }
        else
            op_data->fact_ver++;
resume_10: ;
        if (!(pg.state & PG_ACTIVE))
        {
            deref_object_state(pg, &op_data->object_state, true);
            pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
            return;
        }
        // Forget unstable writes of this object so that no next SYNC picks them up,
        // then wait while some running SYNC still has the object in its stabilize
        // snapshot. Purge and wait must stay atomic and must precede the SEC_DELETE
        // dispatch: a SEC_STABILIZE requeued by the blockstore on EBUSY could
        // otherwise overtake the delete and stabilize a version it removes
        if (!delete_purge_unstable(cur_op))
        {
            return;
        }
        // Submit tombstones / legacy deletes
        op_data->fact_ver = op_data->target_ver;
        if (!pg.enable_tombstones && immediate_commit != IMMEDIATE_ALL)
        {
            // Only for fsync mode and legacy delete: remember delete version
            // so that an object can't be recreated under the same version and doesn't
            // produce a data collision if different data/delete entries disappear
            // without fsync
            pg.del_version[op_data->oid] = (pg_del_t){
                .ver = op_data->fact_ver,
                .seq = ++sync_del_seq,
            };
        }
        submit_primary_del_subops(cur_op, NULL, 0, op_data->object_state ? op_data->object_state->osd_set : pg.cur_loc_set, pg.enable_tombstones);
resume_4:
        if (op_data->n_subops > 0)
        {
            op_data->st = 4;
            return;
        }
resume_5:
        if (op_data->errors > 0)
        {
            if (!pg.enable_tombstones && immediate_commit != IMMEDIATE_ALL)
            {
                // Undo del_version, the object isn't fully deleted
                pg.del_version.erase(op_data->oid);
            }
            if (op_data->done > 0)
            {
                if (pg.enable_tombstones)
                {
                    // Some members have written the tombstone
                    // Remove the object from the old state
                    pg_osd_set_t known_locs;
                    if (op_data->object_state)
                        for (auto & loc : op_data->object_state->osd_set)
                            known_locs.push_back(loc);
                    else if (op_data->orig_ver == 0)
                    {
                        // A tombstone appeared for a previously absent object -
                        // it becomes a counted tombstone head like in the full path
                        pg.total_count++;
                    }
                    remove_object_from_state(op_data->oid, &op_data->object_state, pg);
                    register_tombstone(op_data, pg, false, &known_locs);
                }
                else if (op_data->subops)
                {
                    // Legacy delete - some members have erased the object, some not
                    bool rep = pg.scheme == POOL_SCHEME_REPLICATED;
                    pg_osd_set_t survivors;
                    for (int i = 0; i < op_data->n_subops; i++)
                    {
                        osd_op_t *sub = &op_data->subops[i];
                        if (sub->reply.hdr.retval < 0)
                        {
                            survivors.push_back((pg_obj_loc_t){
                                .role = (uint64_t)(rep ? 0 : sub->req.sec_del.oid.stripe & STRIPE_MASK),
                                .osd_num = sub->osd_num, .loc_bad = 0 });
                        }
                    }
                    remove_object_from_state(op_data->oid, &op_data->object_state, pg);
                    if (survivors.size() > 0)
                    {
                        pg.add_object_to_state(op_data->oid, OBJ_DEGRADED, survivors);
                    }
                }
            }
            // Now we can free subops after using it in register_tombstone
            if (op_data->subops)
            {
                delete[] op_data->subops;
                op_data->subops = NULL;
            }
            deref_object_state(pg, &op_data->object_state, true);
            cur_op->reply.hdr.retval = op_data->errcode;
            goto continue_others;
        }
        if (!(pg.state & PG_ACTIVE))
        {
            pg.ver_override.erase(op_data->oid);
            deref_object_state(pg, &op_data->object_state, true);
            pg_cancel_write_queue(pg, cur_op, op_data->oid, -EPIPE);
            return;
        }
        if (immediate_commit != IMMEDIATE_ALL)
        {
            // Mark PG and OSDs as dirty
            dirty_pgs.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
            for (auto cl_it = msgr.clients.find(cur_op->client_id); cl_it != msgr.clients.end(); )
            {
                cl_it->second->dirty_pgs.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
                break;
            }
            for (auto & chunk: pg.cur_loc_set)
            {
                this->dirty_osds.insert(chunk.osd_num);
            }
            // Autosync
            unstable_write_count++;
            if (unstable_write_count >= autosync_writes)
            {
                unstable_write_count = 0;
                autosync();
            }
        }
        // total_count includes tombstones, phantom delete is a tombstone for an absent object
        if (!pg.enable_tombstones)
        {
            if (!op_data->object_state)
            {
                pg.clean_count--;
            }
            else
            {
                remove_object_from_state(op_data->oid, &op_data->object_state, pg);
                deref_object_state(pg, &op_data->object_state, true);
            }
            pg.total_count--;
        }
        else
        {
            // Cleanup tombstones instantly when possible
            bool inline_forget = immediate_commit == IMMEDIATE_ALL && !(pg.state & PG_LEFT_ON_DEAD);
            bool phantom = !op_data->object_state && op_data->orig_ver == 0;
            if (phantom)
            {
                pg.total_count++;
            }
            else if (!op_data->object_state)
            {
                pg.clean_count--;
            }
            if (!inline_forget)
            {
                // Remember the copy locations before the object state is dropped: the phase 2
                // sweep has to reach outdated and misplaced copies too
                pg_osd_set_t known_locs;
                if (op_data->object_state)
                {
                    // FIXME: Remove known_locs
                    for (auto & loc: op_data->object_state->osd_set)
                    {
                        known_locs.push_back(loc);
                    }
                    remove_object_from_state(op_data->oid, &op_data->object_state, pg);
                    deref_object_state(pg, &op_data->object_state, true);
                }
                register_tombstone(op_data, pg, true, &known_locs);
            }
            else
            {
                // First erase misplaced copies without tombstones
                bool rep = pg.scheme == POOL_SCHEME_REPLICATED;
                if (op_data->object_state)
                {
                    small_vector_t<obj_ver_osd_t, 16> chunks;
                    for (auto & loc : op_data->object_state->osd_set)
                    {
                        if (loc.osd_num == 0)
                            continue;
                        bool in_cur = false;
                        for (auto & c : pg.cur_loc_set)
                            if (c.osd_num == loc.osd_num && (rep || c.role == loc.role))
                                in_cur = true;
                        if (!in_cur)
                        {
                            chunks.push_back((obj_ver_osd_t){
                                .osd_num = loc.osd_num,
                                .oid = {
                                    .inode = op_data->oid.inode,
                                    .stripe = op_data->oid.stripe | (rep ? 0 : loc.role),
                                },
                                .version = op_data->fact_ver,
                            });
                        }
                    }
                    if (chunks.size() > 0)
                    {
                        // handle_primary_subop st++s on batch completion -> resume_6
                        op_data->st = 5;
                        submit_primary_del_batch(cur_op, chunks.data(), chunks.size(), false);
                        if (op_data->n_subops > 0)
                        {
                            return;
                        }
                    }
                }
                goto resume_6;
            }
        }
    }
    cur_op->reply.hdr.retval = 0;
    if (!pg.enable_tombstones)
    {
        // Indicate possibly unfinished (left_on_dead) deletions - only if not a tombstone
        cur_op->reply.del.flags = OSD_DEL_SUPPORT_LEFT_ON_DEAD;
        if (pg.dead_peers.size() > 0)
        {
            int max_del = (OSD_PACKET_SIZE-sizeof(cur_op->reply.del)) / sizeof(uint32_t);
            cur_op->reply.del.flags |= OSD_DEL_LEFT_ON_DEAD;
            cur_op->reply.del.left_on_dead_count = pg.dead_peers.size() < max_del
                ? pg.dead_peers.size() : max_del;
            uint32_t *left_on_dead = (uint32_t*)((&cur_op->reply.del) + 1);
            for (int i = 0; i < cur_op->reply.del.left_on_dead_count; i++)
            {
                left_on_dead[i] = pg.dead_peers[i];
            }
        }
    }
    goto continue_others;
resume_6:
    // Inline cleanup, misplaced copies are erased (or there were none)
    cur_op->reply.hdr.retval = 0;
    if (op_data->errors > 0)
    {
        goto inline_fallback;
    }
    {
        // Step 2: erase the tombstone records themselves
        bool rep = pg.scheme == POOL_SCHEME_REPLICATED;
        std::vector<obj_ver_osd_t> chunks;
        for (auto & loc : pg.cur_loc_set)
        {
            if (loc.osd_num != 0)
            {
                chunks.push_back((obj_ver_osd_t){
                    .osd_num = loc.osd_num,
                    .oid = {
                        .inode = op_data->oid.inode,
                        .stripe = op_data->oid.stripe | (rep ? 0 : loc.role),
                    },
                    .version = op_data->fact_ver,
                });
            }
        }
        // handle_primary_subop st++s on batch completion -> resume_7
        op_data->st = 6;
        submit_primary_del_batch(cur_op, chunks.data(), chunks.size(), false);
        if (op_data->n_subops > 0)
        {
            return;
        }
        goto resume_7;
    }
resume_7:
    if (op_data->errors > 0)
    {
        goto inline_fallback;
    }
    // The object is fully erased
    remove_object_from_state(op_data->oid, &op_data->object_state, pg);
    deref_object_state(pg, &op_data->object_state, true);
    if (pg.state & PG_ACTIVE)
    {
        pg.total_count--;
        if (immediate_commit != IMMEDIATE_ALL)
        {
            dirty_pgs.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
        }
    }
    goto continue_others;
inline_fallback:
    {
        // Cleanup failed halfway - register the tombstone for async cleanup
        pg_osd_set_t known_locs;
        if (op_data->object_state)
        {
            for (auto & loc : op_data->object_state->osd_set)
                known_locs.push_back(loc);
        }
        remove_object_from_state(op_data->oid, &op_data->object_state, pg);
        deref_object_state(pg, &op_data->object_state, true);
        if (pg.state & PG_ACTIVE)
        {
            register_tombstone(op_data, pg, true, &known_locs);
        }
    }
continue_others:
    osd_op_t *next_op = NULL;
    auto next_it = pg.write_queue.find(op_data->oid);
    if (next_it != pg.write_queue.end() && next_it->second == cur_op)
    {
        pg.write_queue.erase(next_it++);
        if (next_it != pg.write_queue.end() && next_it->first == op_data->oid)
            next_op = next_it->second;
    }
    finish_op(cur_op, cur_op->reply.hdr.retval);
    if (next_op)
    {
        // Continue next operation on the same object
        pg_continue_queued_op(next_op);
    }
}

void osd_t::handle_forget_subop(osd_recovery_op_t *op, osd_op_t *sub, bool failed)
{
    if (in_destruction)
    {
        // The OSD is going away: free the subop but do not advance the operation
        if (sub->bs_op)
        {
            delete sub->bs_op;
            sub->bs_op = NULL;
        }
        pending_owned_ops.erase(sub);
        delete sub;
        return;
    }
    // A local leg owns its blockstore_op_t (the remote ones have none)
    if (sub->bs_op)
    {
        delete sub->bs_op;
        sub->bs_op = NULL;
    }
    pending_owned_ops.erase(sub);
    delete sub;
    if (failed)
        op->subops_failed++;
    if (++op->subops_done >= op->subops_expected)
        continue_primary_forget(op->osd_op);
}

// Delete object versions up to <version> on one member
void osd_t::submit_forget_subop(object_id oid, uint64_t version, osd_num_t osd, osd_recovery_op_t *op)
{
    if (osd == this->osd_num)
    {
        // Track through pending_owned_ops to free in destructor
        osd_op_t *lo = new osd_op_t();
        pending_owned_ops.insert(lo);
        op->subops.push_back(lo);
        lo->bs_op = new blockstore_op_t({ .opcode = BS_OP_DELETE, .callback = nullptr, { {
            .oid = oid,
            .version = version,
        } } });
        lo->bs_op->callback = [this, lo, op](blockstore_op_t *bo)
        {
            handle_forget_subop(op, lo, bo->retval < 0);
        };
        bs->enqueue_op(lo->bs_op);
    }
    else
    {
        osd_op_t *sub = new osd_op_t();
        pending_owned_ops.insert(sub);
        op->subops.push_back(sub);
        sub->op_type = OSD_OP_OUT;
        sub->req = (osd_any_op_t){ .sec_del = {
            .header = {
                .magic = SECONDARY_OSD_OP_MAGIC,
                .opcode = OSD_OP_SEC_DELETE,
            },
            .oid = oid,
            .version = version,
            .flags = OSD_OP_RECOVERY_RELATED,
        } };
        sub->callback = [this, sub, oid, version, osd, op](osd_op_t *s)
        {
            if (s->reply.hdr.retval < 0 && log_level > 0)
            {
                printf("Tombstone cleanup delete of %jx:%jx up to v%ju on osd %ju failed: %jd\n",
                    oid.inode, oid.stripe, version, osd, s->reply.hdr.retval);
            }
            handle_forget_subop(op, sub, s->reply.hdr.retval < 0);
        };
        submit_to_osd(sub, osd);
    }
}

// Phase 2 of a tombstone deletion: internal tombstone cleanup operation - erases
// extra copies without the tombstone, then erases the tombstone records themselves.
// Serialized with writes and deletes via pg.write_queue.
void osd_t::continue_primary_forget(osd_op_t *cur_op)
{
    if (in_destruction)
    {
        // The OSD is going away
        return;
    }
    osd_primary_op_data_t *op_data = cur_op->op_data;
    osd_recovery_op_t *op = op_data->recovery_op;
    object_id oid = op->oid;
    pool_pg_num_t pgn = { .pool_id = INODE_POOL(op->oid.inode), .pg_num = map_to_pg(op->oid) };
    auto pg_it = pgs.find(pgn);
    if (pg_it == pgs.end())
    {
        // The PG is gone: destruct the op and return.
        finish_recovery_op(op);
        return;
    }
    pg_t &pg = pg_it->second;
    if (op_data->st == 0)
    {
        // First entry (the readonly/exec drop already happened behind us):
        // pg enters op_data exactly together with the pg.inflight increment
        // it owns - finish_op balances through op_data->pg, so a drop not
        // reaching this point never decrements
        op_data->pg = &pg;
        pg.inflight++;
        // Take the object slot in the queue on common grounds (it also marks
        // st=1). Parked or cancelled - the drained/cancelled op finishes itself
        if (!check_write_queue(cur_op, pg))
        {
            return;
        }
    }
    // true on the paths that completed a full round: the armed state is then
    // dropped for real, otherwise it stays armed for the next scan
    bool forget = false;
    // Invariants every step relies on: the PG is active and quiet, the armed
    // state is still registered and, once pinned, is still the one we pinned,
    // and no leg of the previous batch failed. Losing any of them ends the
    // round: the state stays armed and peering / the next scan re-dispatch
    auto sit = pg.tomb_objects.find(oid);
    if (sit == pg.tomb_objects.end() || !(pg.state & PG_ACTIVE) || !pg.dead_peers.empty() ||
        op->subops_failed > 0 || (op->state && sit->second != op->state))
        goto finish;
    if (cur_op->op_data->st == 2)
        goto resume_2;
    else if (cur_op->op_data->st == 3)
        goto resume_3;
    else if (cur_op->op_data->st == 4)
        goto resume_4;
    assert(cur_op->op_data->st == 1);
    {
        // Pin the armed state: a racing op may unlink the registration and
        // only the reference keeps the entry alive across our batches
        op->state = sit->second;
        op->state->ref_count++;
        bool rep = pg.scheme == POOL_SCHEME_REPLICATED;
        bool have_local = false;
        osd_num_t remote = 0;
        uint64_t local_role = 0, remote_role = 0;
        for (auto & loc : op->state->osd_set)
        {
            if (loc.osd_num == osd_num)
                have_local = true, local_role = loc.role;
            else if (!remote && loc.osd_num && msgr.osd_peers.count(loc.osd_num))
                remote = loc.osd_num, remote_role = loc.role;
        }
        auto look_done = [this, op](osd_op_t *sub, bool recorded, uint64_t ver, bool failed)
        {
            if (recorded && ver > op->tomb_ver)
                op->tomb_ver = ver;
            handle_forget_subop(op, sub, failed);
        };
        op->subops.clear();
        op->subops_done = op->subops_failed = 0;
        op->subops_expected = (have_local ? 1 : 0) + (remote ? 1 : 0);
        cur_op->op_data->st = 2;
        // Find the tombstone version
        if (have_local)
        {
            osd_op_t *lo = new osd_op_t();
            pending_owned_ops.insert(lo);
            op->subops.push_back(lo);
            lo->bs_op = new blockstore_op_t({ .opcode = BS_OP_READ });
            lo->bs_op->oid = { .inode = oid.inode,
                .stripe = rep ? oid.stripe : (oid.stripe | local_role) };
            lo->bs_op->version = UINT64_MAX;
            lo->bs_op->offset = 0;
            lo->bs_op->len = 0;
            lo->bs_op->callback = [lo, look_done](blockstore_op_t *bo)
            {
                bool recorded = bo->retval == -ENODATA;
                // ENOENT and ENODATA are answers, not failures
                bool failed = bo->retval < 0 && bo->retval != -ENODATA && bo->retval != -ENOENT;
                look_done(lo, recorded, recorded ? bo->version : 0, failed);
            };
            bs->enqueue_op(lo->bs_op);
        }
        if (remote)
        {
            osd_op_t *sub = new osd_op_t();
            pending_owned_ops.insert(sub);
            op->subops.push_back(sub);
            sub->op_type = OSD_OP_OUT;
            sub->req = (osd_any_op_t){ .sec_rw = {
                .header = {
                    .magic = SECONDARY_OSD_OP_MAGIC,
                    .opcode = OSD_OP_SEC_READ,
                },
                .oid = { .inode = oid.inode,
                    .stripe = rep ? oid.stripe : (oid.stripe | remote_role) },
                .version = UINT64_MAX,
                .offset = 0,
                .len = 0,
            } };
            sub->callback = [look_done](osd_op_t *s)
            {
                bool recorded = s->reply.hdr.retval == -ENODATA;
                bool failed = s->reply.hdr.retval < 0 &&
                    s->reply.hdr.retval != -ENODATA && s->reply.hdr.retval != -ENOENT;
                look_done(s, recorded, recorded ? s->reply.sec_rw.version : 0, failed);
            };
            submit_to_osd(sub, remote);
        }
        if (op->subops_expected > 0)
        {
            // Otherwise fallthrough to resume_2
            return;
        }
    }
resume_2:
    {
        if (op->tomb_ver == 0)
        {
            // Shouldn't happen, but if it happens, the tombstone doesn't exist anymore
            forget = true;
            goto finish;
        }
        if (log_level > 2)
        {
            printf("Tombstone cleanup of %jx:%jx v%ju\n", oid.inode, oid.stripe, op->tomb_ver);
        }
        bool rep = pg.scheme == POOL_SCHEME_REPLICATED;
        op->subops.clear();
        op->subops_done = op->subops_failed = 0;
        op->subops_expected = 0;
        for (auto & loc : op->state->osd_set)
        {
            if (!(loc.loc_bad & LOC_TOMB) && (loc.loc_bad & LOC_OUTDATED))
                op->subops_expected++;
        }
        cur_op->op_data->st = 3;
        if (immediate_commit != IMMEDIATE_ALL)
        {
            // Remember final delete version so the object can't be recreated
            // with the same version again and can't lead to tombstone/data or
            // even different data collisions if some entries are lost without fsync
            pg.del_version[oid] = (pg_del_t){
                .ver = op->tomb_ver,
                .seq = ++sync_del_seq,
            };
        }
        // First erase all non-tombstone copies; if there were any, phase 2
        // waits at resume_3 for a sync covering these erasures
        for (auto & loc : op->state->osd_set)
        {
            if (!(loc.loc_bad & LOC_TOMB) && (loc.loc_bad & LOC_OUTDATED))
            {
                object_id chunk = { .inode = oid.inode, .stripe = oid.stripe | (rep ? 0 : loc.role) };
                submit_forget_subop(chunk, op->tomb_ver, loc.osd_num, op);
            }
        }
        if (op->subops_expected == 0)
        {
            continue_primary_forget(cur_op);
        }
        return;
    }
resume_3:
    {
        if (op->subops_failed > 0)
        {
            if (immediate_commit != IMMEDIATE_ALL)
            {
                // Undo del_version, the object is not fully deleted yet
                pg.del_version.erase(oid);
            }
            goto finish;
        }
        if (immediate_commit != IMMEDIATE_ALL && op->subops_expected > 0)
        {
            // The erasure is not durable yet: a crash could bring the copies
            // back. Update the state, tag the oid, wait for a sync to cover it
            pg_osd_set_t new_set;
            std::vector<osd_num_t> erased_holders;
            for (auto & loc : op->state->osd_set)
            {
                if (!(loc.loc_bad & LOC_TOMB) && (loc.loc_bad & LOC_OUTDATED))
                    erased_holders.push_back(loc.osd_num);
                else
                    new_set.push_back(loc);
            }
            // mark_object() derives the class from the set and would drop the
            // OBJ_TOMB registration, so re-register the record set directly
            remove_object_from_state(oid, &op->state, pg, false);
            deref_object_state(pg, &op->state, true);
            op->state = pg.add_object_to_state(oid, OBJ_TOMB, new_set);
            op->state->ref_count++;
            report_pg_state(pg);
            for (osd_num_t holder_osd: erased_holders)
            {
                // The sync cycle has to flush the journals carrying the erasures
                this->dirty_osds.insert(holder_osd);
            }
            dirty_pgs.insert(pgn);
            pg.unsynced_deletes[oid] = ++sync_del_seq;
            goto finish;
        }
        // Now erase tombstone records themselves.
        bool rep = pg.scheme == POOL_SCHEME_REPLICATED;
        op->subops.clear();
        op->subops_done = op->subops_failed = 0;
        op->subops_expected = 0;
        for (auto & loc : op->state->osd_set)
        {
            if (loc.loc_bad & LOC_TOMB)
                op->subops_expected++;
        }
        cur_op->op_data->st = 4;
        for (auto & loc : op->state->osd_set)
        {
            if (loc.loc_bad & LOC_TOMB)
            {
                object_id chunk = { .inode = oid.inode, .stripe = oid.stripe | (rep ? 0 : loc.role) };
                submit_forget_subop(chunk, op->tomb_ver, loc.osd_num, op);
            }
        }
        if (op->subops_expected == 0)
        {
            continue_primary_forget(cur_op);
        }
        return;
    }
resume_4:
    {
        // Everything landed: stale copies erased, records erased - the armed
        // recorded-deletion state can finally go
        forget = true;
    }
finish:
    {
        if (forget && op->state)
        {
            // Everything is erased, but maybe not synced yet.
            if (immediate_commit != IMMEDIATE_ALL)
            {
                for (auto & chunk: pg.cur_loc_set)
                {
                    this->dirty_osds.insert(chunk.osd_num);
                }
                dirty_pgs.insert({ .pool_id = pg.pool_id, .pg_num = pg.pg_num });
            }
            auto sit2 = pg.tomb_objects.find(oid);
            assert(sit2 != pg.tomb_objects.end() && sit2->second == op->state);
            remove_object_from_state(oid, &op->state, pg, true);
            // The object stops existing also as a tombstone head - it leaves total_count
            pg.total_count--;
        }
        if (op->state)
        {
            deref_object_state(pg, &op->state, true);
        }
        if (!forget && (pg.state & PG_ACTIVE))
        {
            // Something failed - retry from the event loop
            ringloop->set_immediate([this]() { continue_recovery(); });
        }
        // Release write_queue and continue other operations
        osd_op_t *next_op = NULL;
        auto wit = pg.write_queue.find(oid);
        if (wit != pg.write_queue.end() && wit->second == cur_op)
        {
            pg.write_queue.erase(wit++);
            if (wit != pg.write_queue.end() && wit->first == oid)
                next_op = wit->second;
        }
        if (next_op && !(pg.state & PG_ACTIVE))
        {
            // PG is not active anymore, drop other ops with EPIPE
            pg_cancel_write_queue(pg, next_op, oid, -EPIPE);
            next_op = NULL;
        }
        op->state = NULL;
        // finish_op balances pg.inflight (op_data->pg), frees the op_data block
        // and runs the callback, which deletes osd_op_t and osd_recovery_op_t,
        // so neither of them may be touched below this line
        finish_op(cur_op, 0);
        if (next_op)
            pg_continue_queued_op(next_op);
        return;
    }
}

void osd_t::submit_primary_del_subops(osd_op_t *cur_op, osd_num_t *cur_set, uint64_t set_size, pg_osd_set_t & loc_set, bool as_tombstone)
{
    osd_primary_op_data_t *op_data = cur_op->op_data;
    bool rep = op_data->pg->scheme == POOL_SCHEME_REPLICATED;
    // A primary delete (cur_set == NULL) also has to clear copies the object state
    // doesn't know about: peering drops copies of a *current* role owner that lag
    // behind target, so they are invisible to object_state, never deleted, and they
    // resurrect old bytes under a recreated object (blockstore read-merge walks every
    // version below the newest one). Deleting from every live member is safe: a
    // delete of an absent copy is a 0 no-op.
    int n_extra_roles = cur_set || !op_data->pg ? 0 : op_data->pg->pg_size;
    obj_ver_osd_t extra_chunks[loc_set.size() + (size_t)n_extra_roles];
    int chunks_to_del = 0;
    for (auto & chunk: loc_set)
    {
        // A hole in the set (osd_num 0) owns nothing to delete
        if (chunk.osd_num == 0)
            continue;
        // ordered comparison for EC/XOR, unordered for replicated pools
        if (!cur_set || (rep
            ? !contains_osd(cur_set, set_size, chunk.osd_num)
            : (chunk.osd_num != cur_set[chunk.role])))
        {
            extra_chunks[chunks_to_del++] = (obj_ver_osd_t){
                .osd_num = chunk.osd_num,
                .oid = {
                    .inode = op_data->oid.inode,
                    .stripe = op_data->oid.stripe | (rep ? 0 : chunk.role),
                },
                // Same version as write
                .version = op_data->fact_ver,
            };
        }
    }
    if (!cur_set && op_data->pg)
    {
        pg_t & pg = *op_data->pg;
        for (int role = 0; role < (int)pg.cur_set.size(); role++)
        {
            if (pg.cur_set[role] == 0)
            {
                continue;
            }
            object_id role_oid = {
                .inode = op_data->oid.inode,
                .stripe = op_data->oid.stripe | (rep ? 0 : (uint64_t)role),
            };
            int j;
            for (j = 0; j < chunks_to_del; j++)
            {
                if (extra_chunks[j].osd_num == pg.cur_set[role] &&
                    extra_chunks[j].oid == role_oid)
                {
                    break;
                }
            }
            if (j >= chunks_to_del)
            {
                extra_chunks[chunks_to_del++] = (obj_ver_osd_t){
                    .osd_num = pg.cur_set[role],
                    .oid = role_oid,
                    .version = op_data->fact_ver,
                };
            }
        }
    }
    submit_primary_del_batch(cur_op, extra_chunks, chunks_to_del, as_tombstone);
}

void osd_t::submit_primary_del_batch(osd_op_t *cur_op, obj_ver_osd_t *chunks_to_delete, int chunks_to_delete_count, bool as_tombstone)
{
    osd_primary_op_data_t *op_data = cur_op->op_data;
    op_data->n_subops = chunks_to_delete_count;
    op_data->done = op_data->errors = op_data->errcode = 0;
    if (op_data->n_subops <= 0)
    {
        return;
    }
    osd_op_t *subops = new osd_op_t[chunks_to_delete_count];
    op_data->subops = subops;
    for (int i = 0; i < chunks_to_delete_count; i++)
    {
        auto & chunk = chunks_to_delete[i];
        if (chunk.osd_num == this->osd_num)
        {
            clock_gettime(CLOCK_REALTIME, &subops[i].tv_begin);
            subops[i].op_type = (uint64_t)cur_op;
            subops[i].osd_num = chunk.osd_num;
            subops[i].req.sec_del.oid = chunk.oid;
            subops[i].req.sec_del.version = chunk.version;
            subops[i].bs_op = new blockstore_op_t({
                .opcode = (uint64_t)(as_tombstone ? BS_OP_TOMBSTONE : BS_OP_DELETE),
                .callback = [subop = &subops[i], this](blockstore_op_t *bs_subop)
                {
                    handle_primary_bs_subop(subop);
                },
                { {
                    .oid = chunk.oid,
                    .version = chunk.version,
                } },
            });
            bs->enqueue_op(subops[i].bs_op);
        }
        else
        {
            subops[i].op_type = OSD_OP_OUT;
            subops[i].req = (osd_any_op_t){ .sec_del = {
                .header = {
                    .magic = SECONDARY_OSD_OP_MAGIC,
                    .opcode = (uint64_t)(as_tombstone ? OSD_OP_SEC_TOMBSTONE : OSD_OP_SEC_DELETE),
                },
                .oid = chunk.oid,
                .version = chunk.version,
                .flags = cur_op->client_id == SELF_CLIENT && cur_op->req.hdr.opcode != OSD_OP_SCRUB ? OSD_OP_RECOVERY_RELATED : 0,
            } };
            subops[i].callback = [cur_op, this](osd_op_t *subop)
            {
                handle_primary_subop(subop, cur_op);
            };
            submit_to_osd(&subops[i], chunk.osd_num);
        }
    }
}
