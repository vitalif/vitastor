// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "blockstore_impl.h"
#include "blockstore_internal.h"
#include "allocator.h"

#define _REDIRECT_INTENT 0x101

bool blockstore_impl_t::enqueue_write(blockstore_op_t *op)
{
    clock_gettime(CLOCK_REALTIME, &PRIV(op)->tv_begin);
    return true;
}

void blockstore_impl_t::prepare_meta_block_write(uint32_t modified_block)
{
    if (modified_blocks.find(modified_block) != modified_blocks.end())
        return;
    io_uring_sqe *sqe = get_sqe();
    assert(sqe != NULL);
    ring_data_t *data = ((ring_data_t*)sqe->user_data);
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, dsk.meta_block_size);
    data->iov = (struct iovec){ buf, (size_t)dsk.meta_block_size };
    data->callback = [this, modified_block](ring_data_t *data)
    {
        live = true;
        if (data->res != data->iov.iov_len)
        {
            // FIXME: our state becomes corrupted after a write error. maybe do something better than just die
            disk_error_abort("data write", data->res, data->iov.iov_len);
        }
        auto it = modified_blocks.find(modified_block);
        assert(it != modified_blocks.end());
        free(it->second.buf);
        modified_blocks.erase(it);
        unsynced_meta_write_count++;
        heap->complete_block_write(modified_block);
        ringloop->wakeup();
    };
    assert(((uint64_t)modified_block+2)*dsk.meta_block_size <= dsk.meta_area_size);
    io_uring_prep_writev(
        sqe, dsk.meta_fd, &data->iov, 1, dsk.meta_offset + ((uint64_t)modified_block+1)*dsk.meta_block_size
    );
    pending_modified_blocks.push_back(modified_block);
    modified_blocks[modified_block] = { .sent = false, .buf = buf };
}

bool blockstore_impl_t::meta_block_is_pending(uint32_t modified_block)
{
    auto mb_it = modified_blocks.find(modified_block);
    return mb_it != modified_blocks.end();
}

bool blockstore_impl_t::intent_write_allowed(blockstore_op_t *op, heap_entry_t *obj)
{
    // Parallel writes to the same object are forbidden so "one intent at a time" is fulfilled automatically
    // Intent writes are disabled when metadata fsync is enabled
    if (!dsk.disable_meta_fsync)
    {
        return false;
    }
    // Intent writes are only for replication
    if (op->opcode != BS_OP_WRITE_STABLE)
    {
        return false;
    }
    // Operation size should be less than or equal to atomic write size
    if (!op->len || op->len > dsk.atomic_write_size)
    {
        return false;
    }
    // In-place intent writes must not overwrite the data block under an in-flight read or compaction
    if (heap->is_entry_locked(op->oid))
    {
        return false;
    }
    // Intent-writes are disabled if "absolutely correct during compaction" checksum validation algorithm is enabled
    // We could also do RMW here when perfect_csum_update is enabled, but it's unclear if we need it
    if (perfect_csum_update && dsk.csum_block_size > dsk.bitmap_granularity &&
        ((op->offset % dsk.csum_block_size) || (op->len % dsk.csum_block_size)))
    {
        return false;
    }
    bool ok = false;
    heap->iterate_with_stable(obj, obj->lsn, [&](heap_entry_t *wr, bool stable)
    {
        auto t = wr->type();
        if (!stable)
        {
            // Intent writes are not allowed over unstable writes
            return false;
        }
        else if (t == BS_HEAP_INTENT_WRITE || t == BS_HEAP_BIG_INTENT)
        {
            // Intent writes are not allowed over unfinished intent writes
            ok = (wr->lsn <= heap->get_fsynced_lsn());
        }
        // Intent writes are allowed over BIG_WRITEs even with enable data_fsync
        // because BIG_WRITEs are always fsynced before adding the entry
        else if (t == BS_HEAP_BIG_WRITE)
        {
            // But sadly with one exception: a BIG_WRITE may be a result of compaction, with a
            // reused older LSN, still in progress of being written. In that case it can still
            // disappear after a reboot, and if it disappears, an older small_write may be replayed
            // again over our intent write data if it's there. So we have to check the previous write too...
            if (wr->lsn == flusher->get_flushing_lsn({ .inode = wr->inode, .stripe = wr->stripe }))
            {
                return true;
            }
            ok = true;
        }
        // Intent writes are not allowed over buffered writes and other write types
        return false;
    });
    return ok;
}

int blockstore_impl_t::dequeue_write(blockstore_op_t *op)
{
    if (PRIV(op)->op_state)
    {
        return continue_write(op);
    }
    if (write_iodepth >= max_write_iodepth)
    {
        return 0;
    }
    PRIV(op)->modified_block = UINT32_MAX;
    PRIV(op)->write_type = 0;
    heap_entry_t *obj = heap->read_entry(op->oid);
    if (op->opcode == BS_OP_TOMBSTONE)
    {
        // Record the absence of the object as a versioned record
        // (even of a non-existing object)
        if (!op->version && (!obj || heap->is_absent(obj)))
        {
            // An auto-versioned tombstone can't record anything new
            op->retval = 0;
            op->version = obj ? obj->version : 0;
            FINISH_OP(op);
            return 2;
        }
        uint64_t version = op->version ? op->version : obj->version + 1;
        if (obj && obj->version >= version)
        {
            // A tombstone above the requested version is already OK
            if (obj->type() == BS_HEAP_DELETE && obj->version != 0)
            {
                op->retval = 0;
                op->version = obj->version;
            }
            else
            {
                // The version is occupied by data
                op->retval = -EEXIST;
            }
            FINISH_OP(op);
            return 2;
        }
        PRIV(op)->write_type = BS_HEAP_DELETE;
        BS_SUBMIT_CHECK_SQES(1);
        int res = heap->add_tombstone(op->oid, obj, version, &PRIV(op)->modified_block);
        assert(res != EAGAIN);
        if (res == ENOSPC)
            goto enospc;
        assert(res == 0);
        prepare_meta_block_write(PRIV(op)->modified_block);
        PRIV(op)->pending_ops++;
        PRIV(op)->op_state = 5;
        op->version = version;
        write_iodepth++;
    }
    else if (op->opcode == BS_OP_DELETE)
    {
        // Delete
        // An absent chain (deleted or fully rolled back) is already "not there"
        if (!obj || heap->is_absent(obj, true))
        {
            op->retval = 0;
            FINISH_OP(op);
            return 2;
        }
        if (op->version && obj->version > op->version)
        {
            // Double-check for tombstone removal - do not delete if the object is recreated
            op->retval = 0;
            FINISH_OP(op);
            return 2;
        }
        // A DELETE over a versioned tombstone sweeps it (phase 2 of deletion)
        PRIV(op)->write_type = BS_HEAP_DELETE;
        BS_SUBMIT_CHECK_SQES(1);
        int res = heap->add_delete(obj, &PRIV(op)->modified_block);
        assert(res != EAGAIN);
        if (res == ENOSPC)
            goto enospc;
        assert(res == 0);
        prepare_meta_block_write(PRIV(op)->modified_block);
        PRIV(op)->pending_ops++;
        PRIV(op)->op_state = 5;
        write_iodepth++;
    }
    // FIXME: Allow to do initial writes as buffered, not redirected
    // FIXME: Allow to do direct writes over holes
    else if (!obj || heap->is_absent(obj) || op->offset == 0 && op->len == dsk.data_block_size)
    {
        // Big (redirect) write
        PRIV(op)->write_type = dsk.disable_data_fsync || op->opcode != BS_OP_WRITE_STABLE ? BS_HEAP_BIG_WRITE : _REDIRECT_INTENT;
        BS_SUBMIT_CHECK_SQES(1);
        PRIV(op)->location = heap->find_free_data();
        if (PRIV(op)->location == UINT64_MAX)
        {
enospc:
            if (!heap->get_to_compact_count())
            {
                // no space
                op->retval = -ENOSPC;
                FINISH_OP(op);
                return 2;
            }
            PRIV(op)->wait_for = WAIT_COMPACTION;
            PRIV(op)->wait_detail = heap->get_compacted_count();
            flusher->request_trim();
            return 0;
        }
        uint64_t loc = PRIV(op)->location;
#ifdef BLOCKSTORE_DEBUG
        printf(
            "Allocate offset %ju for %jx:%jx v%ju\n",
            loc, op->oid.inode, op->oid.stripe, op->version
        );
#endif
        heap->use_data(op->oid.inode, PRIV(op)->location);
        io_uring_sqe *sqe = get_sqe();
        ring_data_t *data = ((ring_data_t*)sqe->user_data);
        data->iov = (struct iovec){ op->buf, op->len };
        data->callback = [this, op](ring_data_t *data) { handle_write_event(data, op); };
        assert(loc+op->offset+op->len <= dsk.block_count*dsk.data_block_size);
        io_uring_prep_writev(sqe, dsk.data_fd, &data->iov, 1, dsk.data_offset + loc + op->offset);
        // redirect_intent writes skip the data fsync (resume_2), so they must not take a slot
        if (!dsk.disable_data_fsync && PRIV(op)->write_type == BS_HEAP_BIG_WRITE)
        {
            // use PRIV->lsn for fsync_data_id
            PRIV(op)->lsn = ++data_fsync_next;
            data_fsyncs.push_back(false);
        }
        PRIV(op)->pending_ops++;
        write_iodepth++;
        if (PRIV(op)->write_type == BS_HEAP_BIG_WRITE)
            PRIV(op)->op_state = 1;
        else
            PRIV(op)->op_state = 3;
    }
    else if (intent_write_allowed(op, obj))
    {
        // Direct intent-write
        BS_SUBMIT_CHECK_SQES(1);
        int res = 0;
        if (dsk.csum_block_size <= dsk.bitmap_granularity &&
            (obj->entry_type == (BS_HEAP_BIG_INTENT|BS_HEAP_STABLE) ||
            obj->entry_type == (BS_HEAP_BIG_WRITE|BS_HEAP_STABLE)))
        {
            // Even more simplified BIG_INTENT writes
            // FIXME: Support RMW mode for csum_block_size > bitmap_granularity
            PRIV(op)->write_type = BS_HEAP_BIG_INTENT;
            PRIV(op)->location = obj->big_location(heap);
            res = heap->add_big_intent(op->oid, &obj, op->version, op->offset, op->len, op->bitmap,
                (uint8_t*)op->buf, NULL, &PRIV(op)->modified_block);
            assert(res != EAGAIN);
            if (res == ENOSPC)
                goto enospc;
            if (res == EINVAL)
            {
                op->retval = -EINVAL;
                FINISH_OP(op);
                return 2;
            }
            assert(res == 0);
            PRIV(op)->lsn = obj->lsn;
        }
        else
        {
            PRIV(op)->write_type = BS_HEAP_INTENT_WRITE;
            auto wr = obj;
            while (wr && (wr->type() == BS_HEAP_INTENT_WRITE || wr->type() == BS_HEAP_COMMIT || wr->type() == BS_HEAP_ROLLBACK))
            {
                wr = heap->prev(wr);
            }
            assert(wr && (wr->type() == BS_HEAP_BIG_WRITE || wr->type() == BS_HEAP_BIG_INTENT));
            PRIV(op)->location = wr->big_location(heap);
            res = heap->add_small_write(op->oid, &obj, (BS_HEAP_INTENT_WRITE | (op->opcode == BS_OP_WRITE_STABLE ? BS_HEAP_STABLE : 0)),
                op->version, op->offset, op->len, 0, op->bitmap, (uint8_t*)op->buf, &PRIV(op)->modified_block);
            BS_SUBMIT_CHECK_PLACEMENT(res, obj->lsn);
            if (res == ENOSPC)
                goto enospc;
            if (res == EINVAL)
            {
                op->retval = -EINVAL;
                FINISH_OP(op);
                return 2;
            }
            assert(res == 0);
            PRIV(op)->lsn = obj->lsn;
        }
        prepare_meta_block_write(PRIV(op)->modified_block);
        PRIV(op)->pending_ops++;
        PRIV(op)->op_state = 9;
        write_iodepth++;
    }
    else
    {
        // Small (buffered) overwrite
        // First check if there is free buffer space
        PRIV(op)->write_type = BS_HEAP_SMALL_WRITE;
        uint64_t loc = !op->len ? 0 : heap->find_free_buffer_area(op->len);
        if (loc == UINT64_MAX)
        {
            if (!heap->get_to_compact_count())
            {
                op->retval = -EAGAIN;
                FINISH_OP(op);
                return 2;
            }
            PRIV(op)->wait_for = WAIT_COMPACTION;
            PRIV(op)->wait_detail = heap->get_compacted_count();
            flusher->request_trim();
            return 0;
        }
        // There is sufficient space. Check SQE(s)
        BS_SUBMIT_CHECK_SQES(1 + (op->len > 0 ? 1 : 0));
        int res = heap->add_small_write(op->oid, &obj, (BS_HEAP_SMALL_WRITE | (op->opcode == BS_OP_WRITE_STABLE ? BS_HEAP_STABLE : 0)),
            op->version, op->offset, op->len, loc, op->bitmap, (uint8_t*)op->buf, &PRIV(op)->modified_block);
        BS_SUBMIT_CHECK_PLACEMENT(res, obj->lsn);
        if (res == ENOSPC)
            goto enospc;
        if (res == EINVAL)
        {
            op->retval = -EINVAL;
            FINISH_OP(op);
            return 2;
        }
        assert(res == 0);
        PRIV(op)->lsn = obj->lsn;
        prepare_meta_block_write(PRIV(op)->modified_block);
        PRIV(op)->pending_ops++;
        if (op->len > 0)
        {
            // Prepare buffered data write
            heap->use_buffer_area(op->oid.inode, loc, op->len);
            if (dsk.inmemory_journal)
            {
                memcpy((uint8_t*)buffer_area + loc, op->buf, op->len);
            }
            BS_SUBMIT_GET_SQE(sqe2, data2);
            data2->iov = (struct iovec){ op->buf, op->len };
            data2->callback = [this, op](ring_data_t *data) { handle_write_event(data, op); };
            assert(loc+op->len <= dsk.journal_len);
            io_uring_prep_writev(sqe2, dsk.journal_fd, &data2->iov, 1, dsk.journal_offset + loc);
            PRIV(op)->pending_ops++;
        }
        else
        {
            // Zero-length overwrite. Allowed to bump object version in EC placement groups without actually writing data
        }
        assert(PRIV(op)->pending_ops);
        PRIV(op)->op_state = 5;
        write_iodepth++;
    }
    return 1;
}

int blockstore_impl_t::continue_write(blockstore_op_t *op)
{
    int op_state = PRIV(op)->op_state;
again:
    if (op_state == 2)
        goto resume_2;
    else if (op_state == 4)
        goto resume_4;
    else if (op_state == 6)
        goto resume_6;
    else if (op_state == 8)
        goto resume_8;
    else if (op_state == 10)
        goto resume_10;
    else if (op_state == 11)
        goto resume_11;
    else
    {
        // In progress
        assert(op_state < 10);
        if (PRIV(op)->modified_block != UINT32_MAX &&
            !meta_block_is_pending(PRIV(op)->modified_block))
        {
            PRIV(op)->pending_ops--;
            PRIV(op)->modified_block = UINT32_MAX;
        }
        if (PRIV(op)->pending_ops > 0)
            return 1;
        op_state++;
        goto again;
    }
resume_2:
    // We must fsync all big writes to avoid complex write workflows
    // It's OK for all HDDs and for server SSDs, but slightly worse for desktop SSDs
    if (!dsk.disable_data_fsync)
    {
        // Mark our data write as completed and advance data_fsync_cur
        data_fsyncs[PRIV(op)->lsn - data_fsync_cur - 1] = true;
        while (data_fsyncs.size() > 0 && data_fsyncs.front())
        {
            data_fsyncs.pop_front();
            data_fsync_cur++;
        }
        PRIV(op)->op_state = 11;
        // Then wait for all other data writes currently in progress to do less fsync calls
        // I.e. to fsync data in batches
        PRIV(op)->lsn = data_fsync_cur + data_fsyncs.size();
resume_11:
        if (data_fsync_cur < PRIV(op)->lsn)
        {
            return 1;
        }
        if (PRIV(op)->lsn > data_fsync_sent)
        {
            BS_SUBMIT_GET_SQE(sqe, data);
            io_uring_prep_fsync(sqe, dsk.data_fd, IORING_FSYNC_DATASYNC);
            data->iov = { 0 };
            data->callback = [this, fs = data_fsync_cur](ring_data_t *data)
            {
                live = true;
                if (data->res != 0)
                    disk_error_abort("sync data", data->res, 0);
                if (fs > data_fsync_done)
                {
                    data_fsync_done = fs;
                    ringloop->wakeup();
                }
            };
            data_fsync_sent = data_fsync_cur;
        }
        if (PRIV(op)->lsn > data_fsync_done)
        {
            return 1;
        }
        PRIV(op)->lsn = 0;
    }
resume_4:
    {
        BS_SUBMIT_CHECK_SQES(1);
        auto obj = heap->read_entry(op->oid);
        int res = 0;
        if (PRIV(op)->write_type == _REDIRECT_INTENT)
        {
            res = heap->add_redirect_intent(op->oid, &obj, op->version, op->offset, op->len,
                PRIV(op)->location, op->bitmap, (uint8_t*)op->buf, &PRIV(op)->modified_block);
        }
        else
        {
            res = heap->add_big_write(op->oid, obj, op->opcode == BS_OP_WRITE_STABLE,
                op->version, op->offset, op->len, PRIV(op)->location, op->bitmap, (uint8_t*)op->buf, &PRIV(op)->modified_block);
        }
        assert(res != EAGAIN);
        if (res == ENOSPC)
        {
            if (!heap->get_to_compact_count())
            {
                // no space
                heap->free_data(op->oid.inode, PRIV(op)->location);
                write_iodepth--;
                op->retval = -ENOSPC;
                FINISH_OP(op);
                return 2;
            }
            PRIV(op)->wait_for = WAIT_COMPACTION;
            PRIV(op)->wait_detail = heap->get_compacted_count();
            flusher->request_trim();
            return 0;
        }
        if (res == EINVAL)
        {
            heap->free_data(op->oid.inode, PRIV(op)->location);
            write_iodepth--;
            op->retval = -EINVAL;
            FINISH_OP(op);
            return 2;
        }
        assert(res == 0);
        prepare_meta_block_write(PRIV(op)->modified_block);
        PRIV(op)->pending_ops++;
        PRIV(op)->op_state = 5;
        return 1;
    }
resume_6:
    // Apply throttling to not fill the journal too quickly for the SSD+HDD case
    if (PRIV(op)->write_type == BS_HEAP_SMALL_WRITE && throttle_small_writes)
    {
        // Apply throttling
        timespec tv_end;
        clock_gettime(CLOCK_REALTIME, &tv_end);
        uint64_t exec_us =
            (tv_end.tv_sec - PRIV(op)->tv_begin.tv_sec)*1000000 +
            (tv_end.tv_nsec - PRIV(op)->tv_begin.tv_nsec)/1000;
        // Compare with target execution time
        // 100% free -> target time = 0
        // 0% free -> target time = iodepth/parallelism * (iops + size/bw) / write per second
        uint64_t buffer_free_space = dsk.journal_len - heap->get_buffer_area_used_space();
        uint64_t ref_us =
            (write_iodepth <= throttle_target_parallelism ? 100 : 100*write_iodepth/throttle_target_parallelism)
            * (1000000/throttle_target_iops + op->len*1000000/throttle_target_mbs/1024/1024)
            / 100;
        ref_us -= ref_us * buffer_free_space / dsk.journal_len;
        if (ref_us > exec_us + throttle_threshold_us)
        {
            // Pause reply
            PRIV(op)->pending_ops++;
            PRIV(op)->op_state = 7;
            // Remember that the timer can in theory be called right here
            tfd->set_timer_us(ref_us-exec_us, false, [this, op](int timer_id)
            {
                PRIV(op)->pending_ops--;
                ringloop->wakeup();
            });
            return 1;
        }
    }
resume_8:
    // Acknowledge write
#ifdef BLOCKSTORE_DEBUG
    printf("Ack write %jx:%jx v%ju\n", op->oid.inode, op->oid.stripe, op->version);
#endif
    op->retval = op->len;
    if (PRIV(op)->write_type == BS_HEAP_BIG_WRITE)
    {
        unsynced_data_write_count++;
    }
    else if (PRIV(op)->write_type == BS_HEAP_SMALL_WRITE)
    {
        unsynced_buffer_write_count++;
        heap->complete_lsn_write(PRIV(op)->lsn);
    }
    else if (PRIV(op)->write_type == BS_HEAP_BIG_INTENT ||
        PRIV(op)->write_type == BS_HEAP_INTENT_WRITE)
    {
        unsynced_data_write_count++;
        intent_write_counter++;
        heap->complete_lsn_write(PRIV(op)->lsn);
    }
    else if (PRIV(op)->write_type == _REDIRECT_INTENT)
    {
        unsynced_data_write_count++;
        intent_write_counter++;
    }
    write_iodepth--;
    FINISH_OP(op);
    return 2;
resume_10:
    // Direct intent-write
    // LSN is not marked as completed so big_write won't be freed
    BS_SUBMIT_GET_SQE(sqe, data);
    data->iov = (struct iovec){ op->buf, op->len };
    data->callback = [this, op](ring_data_t *data) { handle_write_event(data, op); };
    assert(PRIV(op)->location + op->offset <= dsk.block_count*dsk.data_block_size);
    io_uring_prep_writev(sqe, dsk.data_fd, &data->iov, 1, dsk.data_offset + PRIV(op)->location + op->offset);
    if (dsk.use_atomic_flag)
        sqe->rw_flags = RWF_ATOMIC;
    PRIV(op)->pending_ops++;
    PRIV(op)->op_state = 7;
    return 1;
}

void blockstore_impl_t::handle_write_event(ring_data_t *data, blockstore_op_t *op)
{
    live = true;
    if (data->res != data->iov.iov_len)
    {
        // FIXME: our state becomes corrupted after a write error. maybe do something better than just die
        disk_error_abort("data write", data->res, data->iov.iov_len);
    }
    PRIV(op)->pending_ops--;
    assert(PRIV(op)->pending_ops >= 0);
    if (PRIV(op)->pending_ops == 0)
    {
        ringloop->wakeup();
    }
}
