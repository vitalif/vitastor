// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#include <malloc.h>
#include "str_util.h"
#include "ringloop_mock.h"
#include "blockstore/v1/impl.h"
#include "blockstore/v1/internal.h"

struct bs_test_t
{
    blockstore_config_t config;
    disk_mock_t *data_disk = NULL;
    disk_mock_t *meta_disk = NULL;
    std::function<bool(io_uring_sqe*)> sqe_handler;
    ring_loop_mock_t *ringloop = NULL;
    timerfd_manager_t *tfd = NULL;
    v1::blockstore_impl_t *bs = NULL;

    ~bs_test_t()
    {
        destroy();
    }

    void destroy_bs()
    {
        if (bs)
        {
            delete bs;
            bs = NULL;
        }
    }

    blockstore_disk_t& dsk()
    {
        return bs->dsk;
    }

    v1::journal_flusher_t* flusher()
    {
        return bs->flusher;
    }

    uint64_t journal_sector_refs(uint64_t sector)
    {
        auto it = bs->journal.used_sectors.find(sector);
        return it == bs->journal.used_sectors.end() ? 0 : it->second;
    }

    uint64_t journal_used_start()
    {
        return bs->journal.used_start;
    }

    uint64_t used_blocks()
    {
        return bs->used_blocks;
    }

    uint64_t free_block_count()
    {
        return bs->get_free_block_count();
    }

    bool is_data_loc_used(uint64_t loc)
    {
        return bs->data_alloc->get(loc / bs->dsk.data_block_size);
    }

    v1::dirty_entry* find_dirty_entry(object_id oid, uint64_t version)
    {
        auto it = bs->dirty_db.find((obj_ver_id){ .oid = oid, .version = version });
        return it == bs->dirty_db.end() ? NULL : &it->second;
    }

    size_t unsynced_big_size()
    {
        return bs->unsynced_big_writes.size();
    }

    void force_compaction()
    {
        printf("triggering compaction\n");
        flusher()->request_trim();
        while (flusher()->get_queue_size())
            ringloop->loop();
        while (flusher()->is_active())
            ringloop->loop();
        flusher()->release_trim();
        assert(!flusher()->get_queue_size());
        printf("compaction complete\n");
    }

    void destroy()
    {
        while (bs && !bs->is_safe_to_stop())
            ringloop->loop();
        destroy_bs();
        if (tfd)
        {
            delete tfd;
            tfd = NULL;
        }
        if (meta_disk)
        {
            delete meta_disk;
            meta_disk = NULL;
        }
        if (data_disk)
        {
            delete data_disk;
            data_disk = NULL;
        }
        if (ringloop)
        {
            delete ringloop;
            ringloop = NULL;
        }
    }

    void default_cfg()
    {
        config["data_device"] = "./test_data.bin";
        config["data_device_size"] = "1073741824";
        config["data_device_sect"] = "4096";
        config["meta_offset"] = "0";
        config["journal_offset"] = "16777216";
        config["data_offset"] = "33554432";
        config["disable_data_fsync"] = "1";
        config["immediate_commit"] = "all";
        config["log_level"] = "10";
        config["meta_format"] = "2";
    }

    void init()
    {
        if (!ringloop)
        {
            ringloop = new ring_loop_mock_t(RINGLOOP_DEFAULT_SIZE, [&](io_uring_sqe *sqe)
            {
                if (sqe_handler && sqe_handler(sqe))
                {
                }
                else if (sqe->fd == MOCK_DATA_FD)
                {
                    bool ok = data_disk->submit(sqe);
                    assert(ok);
                    ringloop->mark_completed((ring_data_t*)sqe->user_data);
                }
                else if (sqe->fd == MOCK_META_FD)
                {
                    bool ok = meta_disk->submit(sqe);
                    assert(ok);
                    ringloop->mark_completed((ring_data_t*)sqe->user_data);
                }
                else
                {
                    assert(0);
                }
            });
        }
        if (!tfd)
        {
            tfd = new timerfd_manager_t(nullptr);
        }
        if (!data_disk)
        {
            data_disk = new disk_mock_t("data disk", parse_size(config["data_device_size"]), config["disable_data_fsync"] != "1");
            data_disk->clear(0, parse_size(config["data_offset"]));
        }
        uint64_t meta_size = parse_size(config["meta_device_size"]);
        if (meta_size && !meta_disk)
        {
            meta_disk = new disk_mock_t("meta disk", meta_size, config["disable_meta_fsync"] != "1");
            meta_disk->clear(0, meta_size);
        }
        if (!bs)
        {
            bs = new v1::blockstore_impl_t(config, ringloop, tfd, true);
            while (!bs->is_started())
                ringloop->loop();
        }
    }

    void exec_op(blockstore_op_t *op)
    {
        bool done = false;
        op->callback = [&](blockstore_op_t *op)
        {
            done = true;
        };
        bs->enqueue_op(op);
        int iters = 0;
        while (!done)
        {
            ringloop->loop();
            iters++;
            if (iters >= 100000)
            {
                fprintf(stderr, "Operation didn't complete in %d iterations - deadlock?\n", iters);
                abort();
            }
        }
        op->callback = nullptr;
    }
};

// Check that journaled data corruption is preserved after flushing
// TODO more variations:
// - block 4k, block 16k
// - write at 16k, write at 36k
// - corrupt data, corrupt journal
// - inmemory, not inmemory
// - partial data checksum block read, full read
// - clean object at 1, at 0 (to check regressions with clean_loc_used)
static void test_preserve_corruption()
{
    printf("\n-- test_preserve_corruption\n");

    bs_test_t test;
    test.default_cfg();
    test.config["inmemory_journal"] = "0";
    test.config["data_csum_type"] = "crc32c";
    test.config["csum_block_size"] = "16384";
    test.init();
    printf("blockstore initialized\n");

    // Big_write without external bitmap(!) - also checks if journaled big_writes
    // are handled correctly (they don't have an external bitmap)
    printf("write v1 0+128k\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 1;
    op.offset = 0;
    op.len = 128*1024;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, op.len);
    memset(op.buf, 0xAA, op.len);
    test.exec_op(&op);
    assert(op.retval == op.len);

    // Small_write
    printf("write v2 16+4k\n");
    op.version = 2;
    op.offset = 16384;
    op.len = 4096;
    memset(op.buf, 0xAB, 4096);
    test.exec_op(&op);
    assert(op.retval == op.len);

    // Check that it's not compacted
    assert(test.flusher()->get_queue_size());

    // Read and verify original data before corruption
    uint64_t small_write_offset = 0, small_write_len = 0;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (sqe->off >= test.dsk().journal_offset && sqe->off < test.dsk().journal_offset + test.dsk().journal_len)
        {
            auto data = ((ring_data_t*)sqe->user_data);
            small_write_offset = sqe->off;
            small_write_len = data->iov.iov_len;
        }
        return false;
    };
    printf("read v2 (before corruption)\n");
    blockstore_op_t read_op;
    read_op.opcode = BS_OP_READ;
    read_op.oid = { .inode = 1, .stripe = 0 };
    read_op.version = 2;
    read_op.offset = 0;
    read_op.len = 128*1024;
    read_op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, read_op.len);
    test.exec_op(&read_op);
    assert(read_op.retval == read_op.len);
    assert(memcheck(read_op.buf, 0xAA, 16*1024));
    assert(memcheck(read_op.buf + 16*1024, 0xAB, 4*1024));
    assert(memcheck(read_op.buf + 20*1024, 0xAA, 108*1024));
    assert(small_write_offset && small_write_len);
    test.sqe_handler = nullptr;

    // Corrupt data on the disk
    printf("corrupting journaled data\n");
    {
        uint8_t *buf = (uint8_t*)malloc_or_die(small_write_len);
        memset(buf, 0xBB, small_write_len);
        io_uring_sqe sqe;
        ring_data_t data = {};
        iovec v = { .iov_base = buf, .iov_len = small_write_len };
        sqe.opcode = IORING_OP_WRITEV;
        sqe.off = small_write_offset;
        sqe.addr = (uint64_t)&v;
        sqe.len = 1;
        sqe.rw_flags = RWF_DSYNC;
        sqe.user_data = (uint64_t)&data;
        bool ok = test.data_disk->submit(&sqe);
        assert(ok);
        assert(data.res == small_write_len);
        free(buf);
    }

    // Read corrupted - should finish with -EDOM
    printf("read v2 (corrupted) - should fail with -EDOM\n");
    read_op.version = UINT64_MAX;
    test.exec_op(&read_op);
    assert(read_op.retval == -EDOM);

    // Read non-corrupted part - should succeed
    printf("read v2 (non-corrupted part) - should succeed\n");
    read_op.version = UINT64_MAX;
    read_op.offset = 32768;
    read_op.len = 16384;
    test.exec_op(&read_op);
    assert(read_op.retval == read_op.len);

    // Check that it's still not compacted
    assert(test.flusher()->get_queue_size());

    // Trigger compaction and intercept journal read
    test.force_compaction();

    // Store v1 can't cancel compaction because the journal is a ring buffer
    // so it compacts the object but preserves corruption
    printf("read v2 (after compaction) - should fail with -EDOM\n");
    read_op.version = UINT64_MAX;
    read_op.offset = 0;
    read_op.len = 128*1024;
    test.exec_op(&read_op);
    assert(read_op.retval == -EDOM);

    // Read non-corrupted part - should succeed
    printf("read v2 (non-corrupted part) - should succeed\n");
    read_op.version = UINT64_MAX;
    read_op.offset = 32768;
    read_op.len = 16384;
    test.exec_op(&read_op);
    assert(read_op.retval == read_op.len);

    free(op.buf);
    free(read_op.buf);
}

static void test_validate_padded_journal()
{
    printf("\n-- test_validate_padded_journal\n");

    bs_test_t test;
    test.default_cfg();
    test.config["inmemory_journal"] = "0";
    test.config["data_csum_type"] = "crc32c";
    test.config["csum_block_size"] = "16384";
    test.init();
    printf("blockstore initialized\n");

    // initialize the beginning of data area with non-zero data to check
    // explicit padding instead of the on-disk data verification
    {
        std::vector<uint8_t> nonzero_data(1048576, 0xF8);
        ring_data_t data;
        io_uring_sqe sqe;
        iovec iov;
        sqe.opcode = IORING_OP_WRITEV;
        sqe.off = test.dsk().data_offset;
        sqe.addr = (uint64_t)&iov;
        sqe.len = 1;
        sqe.rw_flags = 0;
        iov.iov_base = nonzero_data.data();
        iov.iov_len = nonzero_data.size();
        sqe.user_data = (uint64_t)&data;
        bool ok = test.data_disk->submit(&sqe);
        assert(ok);
    }

    printf("write v1 4+32k\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 1;
    op.offset = 4*1024;
    op.len = 32*1024;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, op.len);
    memset(op.buf, 0xAA, op.len);
    test.exec_op(&op);
    assert(op.retval == op.len);

    printf("read v1 0+128k\n");
    blockstore_op_t read_op;
    read_op.opcode = BS_OP_READ;
    read_op.oid = { .inode = 1, .stripe = 0 };
    read_op.version = UINT64_MAX;
    read_op.offset = 0;
    read_op.len = 128*1024;
    read_op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, read_op.len);
    test.exec_op(&read_op);
    assert(read_op.retval == read_op.len);
    assert(memcheck(read_op.buf, 0, 4*1024));
    assert(memcheck(read_op.buf + 4*1024, 0xAA, 32*1024));
    assert(memcheck(read_op.buf + 36*1024, 0, (128-36)*1024));

    printf("read v1 16+16k\n");
    read_op.version = UINT64_MAX;
    read_op.offset = 16*1024;
    read_op.len = 16*1024;
    test.exec_op(&read_op);
    assert(read_op.retval == read_op.len);
    assert(memcheck(read_op.buf, 0xAA, 16*1024));

    printf("read v1 0+16k\n");
    read_op.version = UINT64_MAX;
    read_op.offset = 0;
    read_op.len = 16*1024;
    test.exec_op(&read_op);
    assert(read_op.retval == read_op.len);
    assert(memcheck(read_op.buf, 0, 4*1024));
    assert(memcheck(read_op.buf + 4*1024, 0xAA, 12*1024));

    printf("small_write v2 8+32k\n");
    op.version = 2;
    op.offset = 8*1024;
    op.len = 32*1024;
    memset(op.buf, 0xAB, op.len);
    test.exec_op(&op);
    assert(op.retval == op.len);

    printf("read v1 0+128k\n");
    read_op.version = UINT64_MAX;
    read_op.offset = 0;
    read_op.len = 128*1024;
    test.exec_op(&read_op);
    assert(read_op.retval == read_op.len);

    printf("read v1 16+16k\n");
    read_op.version = UINT64_MAX;
    read_op.offset = 16*1024;
    read_op.len = 16*1024;
    test.exec_op(&read_op);
    assert(read_op.retval == read_op.len);

    printf("read v1 0+16k\n");
    read_op.version = UINT64_MAX;
    read_op.offset = 0;
    read_op.len = 16*1024;
    test.exec_op(&read_op);
    assert(read_op.retval == read_op.len);

    free(op.buf);
    free(read_op.buf);
}

// Check that the flusher can pad a small write which covers only a part of a checksum
// block when the rest of that checksum block is a hole in the clean object.
// The flusher asks for the list of required reads without a buffer (read_buf = NULL),
// so fill_partial_checksum_blocks() must not rebase NULL into a bogus pointer.
static void test_flush_partial_csum_block_over_hole()
{
    printf("\n-- test_flush_partial_csum_block_over_hole\n");

    bs_test_t test;
    test.default_cfg();
    test.config["data_csum_type"] = "crc32c";
    test.config["csum_block_size"] = "8192";
    test.init();
    printf("blockstore initialized\n");

    // Clean version covering 0..8k only, so 8k..16k stays a hole in the clean bitmap
    // while the checksum block 8k..16k gets partially overwritten below
    printf("write v1 0+8k\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 1;
    op.offset = 0;
    op.len = 8*1024;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, op.len);
    memset(op.buf, 0xAA, op.len);
    test.exec_op(&op);
    assert(op.retval == op.len);

    test.force_compaction();

    // Small write aligned at the beginning of checksum block 8k..16k, but not at its end,
    // so the flusher has to pad it with old data - and the padding is a hole
    printf("small_write v2 8+4k\n");
    op.version = 2;
    op.offset = 8*1024;
    op.len = 4*1024;
    memset(op.buf, 0xAB, op.len);
    test.exec_op(&op);
    assert(op.retval == op.len);
    assert(test.flusher()->get_queue_size());

    // Used to segfault in journal_flusher_co::scan_dirty()
    test.force_compaction();

    printf("read v2 0+128k\n");
    blockstore_op_t read_op;
    read_op.opcode = BS_OP_READ;
    read_op.oid = { .inode = 1, .stripe = 0 };
    read_op.version = UINT64_MAX;
    read_op.offset = 0;
    read_op.len = 128*1024;
    read_op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, read_op.len);
    test.exec_op(&read_op);
    assert(read_op.retval == read_op.len);
    assert(memcheck(read_op.buf, 0xAA, 8*1024));
    assert(memcheck(read_op.buf + 8*1024, 0xAB, 4*1024));
    assert(memcheck(read_op.buf + 12*1024, 0, (128-12)*1024));

    free(op.buf);
    free(read_op.buf);
}

// Check that a read which starts before the object's data zero-fills the correct
// part of the read buffer. read_buf is already rebased by read_offset when the
// zero-filling callback runs, so it must not be subtracted a second time.
static void test_read_padded_big_write_at_offset()
{
    printf("\n-- test_read_padded_big_write_at_offset\n");

    bs_test_t test;
    test.default_cfg();
    test.config["data_csum_type"] = "crc32c";
    test.config["csum_block_size"] = "8192";
    test.init();
    printf("blockstore initialized\n");

    // The first write to a non-existent object is a big_write, so the object's data
    // starts at 16k and 0..16k is a hole
    printf("write v1 16+16k\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 1;
    op.offset = 16*1024;
    op.len = 16*1024;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, op.len);
    memset(op.buf, 0xAA, op.len);
    test.exec_op(&op);
    assert(op.retval == op.len);

    // Read 8k..24k. 8k..16k has to be zero-filled, 16k..24k has to be read from the disk.
    // Keep 16k of slack in front of the buffer so that a misplaced zero-fill lands in the
    // slack and fails the assertions below instead of corrupting the heap.
    printf("read v1 8+16k\n");
    uint8_t *read_base = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 32*1024);
    blockstore_op_t read_op;
    read_op.opcode = BS_OP_READ;
    read_op.oid = { .inode = 1, .stripe = 0 };
    read_op.version = UINT64_MAX;
    read_op.offset = 8*1024;
    read_op.len = 16*1024;
    read_op.buf = read_base + 16*1024;
    memset(read_base, 0xCC, 32*1024);
    test.exec_op(&read_op);
    assert(read_op.retval == read_op.len);
    assert(memcheck((uint8_t*)read_op.buf, 0, 8*1024));
    assert(memcheck((uint8_t*)read_op.buf + 8*1024, 0xAA, 8*1024));
    // The slack in front of the buffer must be untouched
    assert(memcheck(read_base, 0xCC, 16*1024));

    free(op.buf);
    free(read_base);
}

// Check that a clean object with several holes inside one checksum block is read correctly.
// Such a read used to abort with assert(fulfilled == read_op->len) in dequeue_read():
// read_range_fulfilled() inserted all zero-fill ranges of a single hole at the same position,
// so read_vec ended up unsorted and the next find_holes() reported an already zero-filled
// range as a hole again, adding its length to `fulfilled` for the second time
static void test_read_sparse_clean_bitmap_multi_zero_runs()
{
    printf("\n-- test_read_sparse_clean_bitmap_multi_zero_runs\n");

    bs_test_t test;
    test.default_cfg();
    test.config["block_size"] = "131072";
    test.config["data_csum_type"] = "crc32c";
    // 8 bitmap granules per checksum block
    test.config["csum_block_size"] = "32768";
    test.init();
    printf("blockstore initialized\n");

    // The first write to a non-existent object is a big_write, so the bitmap built for the
    // clean entry during compaction has granule 0 and granules 6..7 of checksum block 0
    // clear and granules 1..5 set - that is, two separate zero runs inside one checksum block
    printf("write v1 4+20k\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 1;
    op.offset = 4*1024;
    op.len = 20*1024;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, op.len);
    memset(op.buf, 0xAA, op.len);
    test.exec_op(&op);
    assert(op.retval == op.len);

    // read_range_fulfilled() is only reached for clean objects - the journal path passes
    // clean_entry_bitmap = NULL because journal writes don't have holes - so compact first
    test.force_compaction();

    // Read the whole checksum block: 0..4k and 24..32k are zero-filled from the bitmap,
    // 4..24k is read from the disk.
    // Keep 32k of slack in front of the buffer so that a misplaced zero-fill lands in the
    // slack and fails the assertions below instead of corrupting the heap.
    printf("read v1 0+32k\n");
    uint8_t *read_base = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 64*1024);
    memset(read_base, 0xCC, 64*1024);
    blockstore_op_t read_op;
    read_op.opcode = BS_OP_READ;
    read_op.oid = { .inode = 1, .stripe = 0 };
    read_op.version = UINT64_MAX;
    read_op.offset = 0;
    read_op.len = 32*1024;
    read_op.buf = read_base + 32*1024;
    test.exec_op(&read_op);
    assert(read_op.retval == read_op.len);
    assert(memcheck(read_op.buf, 0, 4*1024));
    assert(memcheck(read_op.buf + 4*1024, 0xAA, 20*1024));
    assert(memcheck(read_op.buf + 24*1024, 0, 8*1024));
    // The slack in front of the buffer must be untouched
    assert(memcheck(read_base, 0xCC, 32*1024));

    // The same over the whole object - checksum blocks 1..3 are completely unallocated
    printf("read v1 0+128k\n");
    read_op.offset = 0;
    read_op.len = 128*1024;
    read_op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, read_op.len);
    test.exec_op(&read_op);
    assert(read_op.retval == read_op.len);
    assert(memcheck(read_op.buf, 0, 4*1024));
    assert(memcheck(read_op.buf + 4*1024, 0xAA, 20*1024));
    assert(memcheck(read_op.buf + 24*1024, 0, (128-24)*1024));

    free(read_op.buf);
    free(read_base);
    free(op.buf);
}

// Check that a read which doesn't intersect the object's data at all is zero-filled
// inside the read buffer. The first write to a non-existent object is a big_write with
// the offset and length of that write, so the dirty entry may cover any part of the
// block - and a read of any other part of the same block gets an item range which lies
// completely before or completely after it.
static void test_read_padded_big_write_outside_read()
{
    printf("\n-- test_read_padded_big_write_outside_read\n");

    bs_test_t test;
    test.default_cfg();
    test.config["data_csum_type"] = "crc32c";
    test.config["csum_block_size"] = "8192";
    test.init();
    printf("blockstore initialized\n");

    // The first write to a non-existent object is a big_write, so the object's data
    // is 16k..32k and the rest of the block is a hole
    printf("write v1 16+16k\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 1;
    op.offset = 16*1024;
    op.len = 16*1024;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, op.len);
    memset(op.buf, 0xAA, op.len);
    test.exec_op(&op);
    assert(op.retval == op.len);

    // Keep 128k of slack on both sides of the read buffer so that a misplaced zero-fill
    // lands in the slack and fails the assertions below instead of corrupting the heap
    uint8_t *read_base = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 3*128*1024);
    blockstore_op_t read_op;
    read_op.opcode = BS_OP_READ;
    read_op.oid = { .inode = 1, .stripe = 0 };
    read_op.version = UINT64_MAX;
    read_op.buf = read_base + 128*1024;

    // Read 0..8k - the whole read is in front of the object's data
    printf("read v1 0+8k\n");
    read_op.offset = 0;
    read_op.len = 8*1024;
    memset(read_base, 0xCC, 3*128*1024);
    test.exec_op(&read_op);
    assert(read_op.retval == read_op.len);
    assert(memcheck((uint8_t*)read_op.buf, 0, 8*1024));
    // The slack around the buffer must be untouched
    assert(memcheck(read_base, 0xCC, 128*1024));
    assert(memcheck(read_base + 128*1024 + 8*1024, 0xCC, 2*128*1024 - 8*1024));

    // Read 40k..56k - the whole read is behind the object's data
    printf("read v1 40+16k\n");
    read_op.offset = 40*1024;
    read_op.len = 16*1024;
    memset(read_base, 0xCC, 3*128*1024);
    test.exec_op(&read_op);
    assert(read_op.retval == read_op.len);
    assert(memcheck((uint8_t*)read_op.buf, 0, 16*1024));
    // The slack around the buffer must be untouched
    assert(memcheck(read_base, 0xCC, 128*1024));
    assert(memcheck(read_base + 128*1024 + 16*1024, 0xCC, 2*128*1024 - 16*1024));

    free(op.buf);
    free(read_base);
}

// Check that read is retried and temporary read buffers are freed correctly (LSAN)
// TODO: Check retries in other configuration
static void test_read_retry_on_ring_full_1M_csum4k_clean()
{
    printf("\n-- test_read_retry_on_ring_full_1M_csum4k_clean\n");

    bs_test_t test;
    test.default_cfg();
    test.config["inmemory_metadata"] = "0";
    test.config["block_size"] = "1048576";
    test.config["data_csum_type"] = "crc32c";
    test.config["csum_block_size"] = "4096";
    test.init();
    printf("blockstore initialized\n");

    // Big_write without external bitmap(!) - also checks if journaled big_writes
    // are handled correctly (they don't have an external bitmap)
    printf("write v1 0+1M\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 1;
    op.offset = 0;
    op.len = 1024*1024;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, op.len);
    memset(op.buf, 0xAA, op.len);
    test.exec_op(&op);
    assert(op.retval == op.len);

    // Wait for flushing
    test.force_compaction();

    // Read with retry
    printf("read with ring-full-retries\n");
    blockstore_op_t read_op;
    read_op.opcode = BS_OP_READ;
    read_op.oid = { .inode = 1, .stripe = 0 };
    read_op.version = 2;
    read_op.offset = 0;
    read_op.len = 1024*1024;
    read_op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, read_op.len);
    int req_count = 0;
    int retry_on = 0;
    bool done = false;
    read_op.callback = [&](blockstore_op_t *op)
    {
        done = true;
    };
    // Force a retry after each sqe
    test.ringloop->set_fake_full([&]
    {
        if (req_count == retry_on)
        {
            printf("hit retry on sqe %d\n", req_count);
            req_count = 0;
            retry_on++;
            return true;
        }
        req_count++;
        return false;
    });
    test.bs->enqueue_op(&read_op);
    while (!done)
        test.ringloop->loop();
    read_op.callback = nullptr;
    assert(read_op.retval == read_op.len);

    free(op.buf);
    free(read_op.buf);
}

static void test_read_free_clean_loc_used()
{
    printf("\n-- test_read_free_clean_loc_used\n");

    bs_test_t test;
    test.default_cfg();
    test.init();
    printf("blockstore initialized\n");

    // big_write (block 0)
    printf("write obj2 v1 0+128k\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = { .inode = 2, .stripe = 0 };
    op.version = 1;
    op.offset = 0;
    op.len = 128*1024;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, op.len);
    memset(op.buf, 0xAA, op.len);
    test.exec_op(&op);
    assert(op.retval == op.len);

    // big_write (block 1)
    printf("write v1 0+128k\n");
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 1;
    test.exec_op(&op);
    assert(op.retval == op.len);

    // Force compaction
    test.force_compaction();

    // Start reading it but pause SQE completion
    printf("start reading 0+128k\n");
    ring_data_t *data_read = NULL;
    uint64_t read_loc = 0;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (sqe->off >= test.dsk().data_offset && sqe->fd == MOCK_DATA_FD && !data_read)
        {
            bool ok = test.data_disk->submit(sqe);
            assert(ok);
            read_loc = sqe->off - test.dsk().data_offset;
            data_read = (ring_data_t*)sqe->user_data;
            return true;
        }
        return false;
    };
    blockstore_op_t read_op;
    read_op.opcode = BS_OP_READ;
    read_op.oid = { .inode = 1, .stripe = 0 };
    read_op.version = 1;
    read_op.offset = 0;
    read_op.len = 128*1024;
    read_op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, read_op.len);
    bool done_read = false;
    read_op.callback = [&](blockstore_op_t *op)
    {
        done_read = true;
    };
    test.bs->enqueue_op(&read_op);
    while (!data_read)
        test.ringloop->loop();

    // Overwrite the object
    printf("write v2 0+128k\n");
    op.version = 2;
    memset(op.buf, 0xBB, op.len);
    test.exec_op(&op);
    assert(op.retval == op.len);

    // Force compaction
    test.force_compaction();

    // Check that the old location is still not freed
    printf("checking that data location 0x%jx is still used\n", read_loc);
    assert(test.is_data_loc_used(read_loc));
    printf("completing read\n");
    test.ringloop->mark_completed(data_read);
    data_read = NULL;
    while (!done_read)
        test.ringloop->loop();
    read_op.callback = NULL;
    printf("checking that data location 0x%jx is freed\n", read_loc);
    assert(!test.is_data_loc_used(read_loc));

    assert(read_op.retval == read_op.len);

    free(op.buf);
    free(read_op.buf);
}

// A read which starts after a flush has finished must verify checksums even if
// an older read, which overlapped the flush, still holds the same clean block.
// And that older read must not fail with a false -EDOM, neither when the flush
// changes the block in place, nor when it moves the object to a new block (big)
static void test_read_after_flush_verifies_csum(const char *csum_block_size, bool big)
{
    printf("\n-- test_read_after_flush_verifies_csum csum_block_size=%s%s\n", csum_block_size, big ? " big" : "");

    bs_test_t test;
    test.default_cfg();
    test.config["data_csum_type"] = "crc32c";
    test.config["csum_block_size"] = csum_block_size;
    test.init();

    printf("write v1 0+128k\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 1;
    op.offset = 0;
    op.len = 128*1024;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, op.len);
    memset(op.buf, 0xAA, op.len);
    test.exec_op(&op);
    assert(op.retval == op.len);
    test.force_compaction();

    printf("start read A 0+128k and pause its completion\n");
    ring_data_t *data_read = NULL;
    uint64_t clean_loc = 0;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (sqe->off >= test.dsk().data_offset && sqe->fd == MOCK_DATA_FD && !data_read)
        {
            bool ok = test.data_disk->submit(sqe);
            assert(ok);
            clean_loc = sqe->off - test.dsk().data_offset;
            data_read = (ring_data_t*)sqe->user_data;
            return true;
        }
        return false;
    };
    blockstore_op_t read_a;
    read_a.opcode = BS_OP_READ;
    read_a.oid = op.oid;
    read_a.version = UINT64_MAX;
    read_a.offset = 0;
    read_a.len = 128*1024;
    read_a.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, read_a.len);
    bool done_a = false;
    read_a.callback = [&](blockstore_op_t *op) { done_a = true; };
    test.bs->enqueue_op(&read_a);
    while (!data_read)
        test.ringloop->loop();

    printf("write v2 %s and flush it while read A is running\n", big ? "0+128k" : "16k+4k");
    op.version = 2;
    op.offset = big ? 0 : 16384;
    op.len = big ? 128*1024 : 4096;
    memset(op.buf, 0xBB, op.len);
    test.exec_op(&op);
    assert(op.retval == op.len);
    test.force_compaction();

    // The object is moved by a big write, so there's nothing to corrupt in the old block
    if (!big)
    {
        printf("corrupt clean data at 64k\n");
        uint8_t *buf = (uint8_t*)malloc_or_die(4096);
        memset(buf, 0xCC, 4096);
        io_uring_sqe sqe = {};
        ring_data_t data = {};
        iovec v = { .iov_base = buf, .iov_len = 4096 };
        sqe.opcode = IORING_OP_WRITEV;
        sqe.off = test.dsk().data_offset + clean_loc + 65536;
        sqe.addr = (uint64_t)&v;
        sqe.len = 1;
        sqe.user_data = (uint64_t)&data;
        bool ok = test.data_disk->submit(&sqe);
        assert(ok);
        assert(data.res == 4096);
        free(buf);
    }

    printf("read B 64k+16k, started after the flush - should %s\n", big ? "succeed" : "fail with -EDOM");
    blockstore_op_t read_b;
    read_b.opcode = BS_OP_READ;
    read_b.oid = op.oid;
    read_b.version = UINT64_MAX;
    read_b.offset = 65536;
    read_b.len = 16384;
    read_b.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, read_b.len);
    test.exec_op(&read_b);
    assert(read_b.retval == (big ? (int)read_b.len : -EDOM));

    printf("complete read A - it overlapped the flush, so it isn't verified\n");
    test.ringloop->mark_completed(data_read);
    while (!done_a)
        test.ringloop->loop();
    assert(read_a.retval == read_a.len);

    free(op.buf);
    free(read_a.buf);
    free(read_b.buf);
}

static void test_meta_tail_reload()
{
    printf("\n-- test_meta_tail_reload\n");

    bs_test_t test;
    test.default_cfg();
    test.init();
    printf("blockstore initialized\n");

    {
        // write an overflowing metadata entry
        auto & dsk = test.dsk();
        ring_data_t data = {};
        io_uring_sqe sqe = {};
        clean_disk_entry *new_entry = (clean_disk_entry *)malloc_or_die(dsk.clean_entry_size);
        memset(new_entry, 0, dsk.clean_entry_size);
        iovec iov = { .iov_base = new_entry, .iov_len = dsk.clean_entry_size };
        sqe.opcode = IORING_OP_WRITEV;
        sqe.off = dsk.meta_offset + (2 + dsk.block_count / (dsk.meta_block_size / dsk.clean_entry_size)) * dsk.meta_block_size;
        sqe.addr = (uint64_t)&iov;
        sqe.len = 1;
        sqe.flags = RWF_DSYNC;
        sqe.user_data = (uint64_t)&data;
        // Entry data
        new_entry->oid = { .inode = 1, .stripe = 0 };
        new_entry->version = 1;
        *(uint32_t*)new_entry->bitmap = 0xFFFFFFFF;
        *(uint32_t*)((uint8_t*)new_entry + dsk.clean_entry_size - 4) = crc32c(0, new_entry, dsk.clean_entry_size - 4);
        bool ok = test.data_disk->submit(&sqe);
        assert(ok);
        free(new_entry);
    }

    test.destroy_bs();

    test.init();
    assert(!test.used_blocks());

    printf("blockstore re-initialized with an overflowing entry\n");
}

static void test_write_no_space_eagain()
{
    printf("\n-- test_write_no_space_eagain\n");

    bs_test_t test;
    test.default_cfg();
    // 1 MB journal (data_offset 32 MB - journal_offset), so it fills in a few hundred writes
    test.config["journal_offset"] = std::to_string(31*1024*1024);
    test.init();
    printf("blockstore initialized\n");

    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 4096);
    memset(buf, 0xAA, 4096);

    // fill the journal with unstable writes
    int i = 0, blocked_retval = 0;
    auto do_write = [&]()
    {
        blockstore_op_t op;
        op.opcode = BS_OP_WRITE;
        op.oid = { .inode = 1, .stripe = (uint64_t)(i % 4) * 0x20000 };
        op.version = 1 + i / 4;
        op.offset = 0;
        op.len = 4096;
        op.buf = buf;
        test.exec_op(&op);
        if (op.retval != (int)op.len)
            blocked_retval = op.retval;
    };
    for (i = 0; i < 100000 && !blocked_retval; i++)
        do_write();
    printf("write #%d refused with retval=%d\n", i, blocked_retval);
    assert(blocked_retval == -EAGAIN);

    // check that a stabilize operation and one more write can proceed
    // journal space_check is simplified so it requires slightly more space than actually needed
    {
        blockstore_op_t op;
        op.opcode = BS_OP_STABLE;
        op.len = 4;
        op.buf = (uint8_t*)malloc_or_die(4 * sizeof(obj_ver_id));
        ((obj_ver_id*)op.buf)[0] = {
            .oid = { .inode = 1, .stripe = 0 },
            .version = 2,
        };
        ((obj_ver_id*)op.buf)[1] = {
            .oid = { .inode = 1, .stripe = 0x20000 },
            .version = 2,
        };
        ((obj_ver_id*)op.buf)[2] = {
            .oid = { .inode = 1, .stripe = 0x40000 },
            .version = 1,
        };
        ((obj_ver_id*)op.buf)[3] = {
            .oid = { .inode = 1, .stripe = 0x60000 },
            .version = 1,
        };
        test.exec_op(&op);
        assert(op.retval == 0);
        free(op.buf);
    }

    blocked_retval = 0;
    do_write();
    assert(!blocked_retval);

    free(buf);
}


// selective_sync() must not lose the versions it selected when the immediate
// sync runs out of journal space (-EAGAIN) and restores them to the unsynced lists
static void test_selective_sync_eagain()
{
    printf("\n-- test_selective_sync_eagain\n");

    bs_test_t test;
    test.default_cfg();
    test.config["immediate_commit"] = "none";
    test.config["disable_data_fsync"] = "1";
    test.config["autosync_writes"] = "0";
    // Keep journal entry sizes independent of default_cfg() defaults:
    // block_size/bitmap_granularity give a 4-byte clean entry bitmap, so a big
    // write journal entry is 60 bytes and a delete entry is 40 bytes
    test.config["block_size"] = "131072";
    test.config["bitmap_granularity"] = "4096";
    // 1 MB journal (data_offset is 32 MB)
    test.config["journal_offset"] = std::to_string(31*1024*1024);
    test.init();
    assert(test.dsk().clean_entry_bitmap_size == 4);
    printf("blockstore initialized\n");

    // Prepare a small-write object and flush it so that subsequent writes are
    // small writes (not initial big writes) and the journal is clean
    object_id small_oid = { .inode = 2, .stripe = 0 };
    object_id del_oid = { .inode = 3, .stripe = 0 };
    uint8_t *small_buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 4096);
    memset(small_buf, 0xBB, 4096);
    blockstore_op_t op;
    for (object_id oid: { small_oid, del_oid })
    {
        op.opcode = BS_OP_WRITE_STABLE;
        op.oid = oid;
        op.version = 1;
        op.offset = 0;
        op.len = 4096;
        op.buf = small_buf;
        test.exec_op(&op);
        assert(op.retval == 4096);
    }
    op.opcode = BS_OP_SYNC;
    op.buf = NULL;
    op.len = 0;
    test.exec_op(&op);
    assert(op.retval == 0);
    assert(test.used_blocks() == 2);
    test.force_compaction();
    assert(test.used_blocks() == 2);

    // Write a big object which stays unsynced in unsynced_big_writes
    object_id big_oid = { .inode = 1, .stripe = 0 };
    uint8_t *big_buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 128*1024);
    memset(big_buf, 0xAA, 128*1024);
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = big_oid;
    op.version = 1;
    op.offset = 0;
    op.len = 128*1024;
    op.buf = big_buf;
    test.exec_op(&op);
    assert(op.retval == 128*1024);
    assert(test.unsynced_big_size() == 1);

    // Fill the journal with unsynced small writes
    int i = 0, retval = 0;
    for (; i < 10000 && retval != -EAGAIN; i++)
    {
        // Instant small writes don't reserve journal space for future syncs,
        // so the journal gets physically full
        op.opcode = BS_OP_WRITE_STABLE;
        op.oid = small_oid;
        op.version = 0;
        op.offset = 0;
        op.len = 4096;
        op.buf = small_buf;
        test.exec_op(&op);
        retval = op.retval;
    }
    assert(retval == -EAGAIN);
    assert(test.unsynced_big_size() == 1);

    // Fill the rest of the journal sector with zero-length writes
    retval = 0;
    int z = 0;
    for (; z < 1000 && retval != -EAGAIN; z++)
    {
        op.opcode = BS_OP_WRITE_STABLE;
        op.oid = small_oid;
        op.version = 0;
        op.offset = 0;
        op.len = 0;
        op.buf = NULL;
        test.exec_op(&op);
        retval = op.retval;
    }
    assert(retval == -EAGAIN);
    assert(test.unsynced_big_size() == 1);

    // Delete a clean object to fill the last few bytes of the journal sector:
    // a big write journal entry is 60 bytes, the delete entry is 40 bytes
    op.opcode = BS_OP_DELETE;
    op.oid = del_oid;
    op.version = 0;
    op.offset = 0;
    op.len = 0;
    op.buf = NULL;
    test.exec_op(&op);
    assert(op.retval == 0);

    // Stabilizing the big write has to sync it first. The immediate selective
    // sync fails with -EAGAIN, so the version must return to unsynced_big_writes
    // and the operation must fail with -EAGAIN instead of hanging forever
    obj_ver_id ov = { .oid = big_oid, .version = 1 };
    blockstore_op_t st;
    st.opcode = BS_OP_STABLE;
    st.buf = (uint8_t*)&ov;
    st.len = 1;
    test.exec_op(&st);
    assert(st.retval == -EAGAIN);
    assert(test.unsynced_big_size() == 1);

    // A following SYNC still has to cover the big write, so it must
    // also fail with -EAGAIN instead of reporting success without journaling it
    blockstore_op_t sy;
    sy.opcode = BS_OP_SYNC;
    sy.buf = NULL;
    sy.len = 0;
    test.exec_op(&sy);
    assert(sy.retval == -EAGAIN);

    // The journal is still full with unsynced writes, so just drop the store
    test.destroy_bs();
    free(big_buf);
    free(small_buf);
}

// Check null dereference in read_bitmap over DELETE
static void test_read_bitmap_of_deleted_object()
{
    printf("\n-- test_read_bitmap_of_deleted_object\n");

    bs_test_t test;
    test.default_cfg();
    // 128k/16k*4 = 32 bytes of checksums --> dyn_data allocated dynamically
    test.config["data_csum_type"] = "crc32c";
    test.config["csum_block_size"] = "16384";
    test.init();
    printf("blockstore initialized\n");

    uint8_t bmp[16];
    memset(bmp, 0xCC, sizeof(bmp));

    printf("write v1 0+128k\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 1;
    op.offset = 0;
    op.len = 128*1024;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, op.len);
    op.bitmap = bmp;
    memset(op.buf, 0xAA, op.len);
    test.exec_op(&op);
    assert(op.retval == op.len);

    {
        // Check that big_write is here and with dyn_data
        v1::dirty_entry *de = test.find_dirty_entry(op.oid, 1);
        assert(de != NULL);
        assert(de->dyn_data != NULL);
    }

    {
        uint64_t version = 0;
        assert(test.dsk().clean_entry_bitmap_size <= sizeof(bmp));
        memset(bmp, 0, sizeof(bmp));
        assert(test.bs->read_bitmap(op.oid, UINT64_MAX, bmp, &version) == 0);
        assert(version == 1);
        assert(memcheck(bmp, 0xCC, test.dsk().clean_entry_bitmap_size));
    }

    {
        printf("delete v2\n");
        blockstore_op_t del_op;
        del_op.opcode = BS_OP_DELETE;
        del_op.oid = { .inode = 1, .stripe = 0 };
        del_op.version = 2;
        test.exec_op(&del_op);
        assert(del_op.retval == 0);
    }

    {
        // Check that the delete is still in dirty_db
        v1::dirty_entry *de = test.find_dirty_entry(op.oid, 2);
        assert(de != NULL);
        assert((de->state & BS_ST_TYPE_MASK) == BS_ST_DELETE);
        assert(de->dyn_data == NULL);
    }

    auto check_deleted_bmp = [&]()
    {
        uint64_t version = UINT64_MAX;
        memset(bmp, 0xCC, sizeof(bmp));
        assert(test.bs->read_bitmap(op.oid, UINT64_MAX, bmp, &version) == -ENOENT);
        assert(version == 0);
        assert(memcheck(bmp, 0, test.dsk().clean_entry_bitmap_size));
    };
    printf("read_bitmap of the deleted object - should be -ENOENT\n");
    check_deleted_bmp();

    {
        // Reading the data must agree with that
        printf("read of the deleted object - should be -ENOENT\n");
        blockstore_op_t read_op;
        read_op.opcode = BS_OP_READ;
        read_op.oid = { .inode = 1, .stripe = 0 };
        read_op.version = UINT64_MAX;
        read_op.offset = 0;
        read_op.len = 128*1024;
        read_op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, read_op.len);
        test.exec_op(&read_op);
        assert(read_op.retval == -ENOENT);
        free(read_op.buf);
    }

    // And once the delete is flushed too, via the clean_db path
    test.force_compaction();
    printf("read_bitmap after the delete is flushed - should be -ENOENT\n");
    check_deleted_bmp();

    // Write over delete to also check that it doesn't read NULL dyn_data
    printf("write v3 0+128k over the delete\n");
    op.version = 3;
    memset(op.buf, 0xAB, op.len);
    memset(bmp, 0xDE, sizeof(bmp));
    test.exec_op(&op);
    assert(op.retval == op.len);

    {
        uint64_t version = 0;
        memset(bmp, 0, sizeof(bmp));
        assert(test.bs->read_bitmap(op.oid, UINT64_MAX, bmp, &version) == 0);
        assert(memcheck(bmp, 0xDE, test.dsk().clean_entry_bitmap_size));
        assert(version == 3);
    }

    free(op.buf);
}

// used_blocks and inode_space_stats count one data block per object and only when a big_write
// or a delete is marked stable. counters should persist correctly over a restart.
static void test_used_blocks_replay_stable_over_small_write()
{
    printf("\n-- test_used_blocks_replay_stable_over_small_write\n");

    bs_test_t test;
    test.default_cfg();
    test.init();
    printf("blockstore initialized\n");

    uint64_t block_count = test.dsk().block_count;
    assert(!test.used_blocks());

    blockstore_op_t op;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 128*1024);
    memset(op.buf, 0xAA, 128*1024);

    // Unstable big write. BS_OP_WRITE (not WRITE_STABLE) so that it needs an explicit
    // BS_OP_STABLE and stays in dirty_db until then.
    printf("write v1 0+128k (big)\n");
    op.opcode = BS_OP_WRITE;
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 1;
    op.offset = 0;
    op.len = 128*1024;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    // Small write - the entry that used to be misread as "the block is already counted"
    printf("write v2 0+4k (small)\n");
    op.version = 2;
    op.len = 4096;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    printf("write v3 0+128k (big)\n");
    op.version = 3;
    op.len = 128*1024;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    printf("stabilize v3\n");
    op.opcode = BS_OP_STABLE;
    op.len = 1;
    *((obj_ver_id*)op.buf) = (obj_ver_id){ .oid = { .inode = 1, .stripe = 0 }, .version = 3 };
    test.exec_op(&op);
    assert(op.retval == 0);
    // The live path walks the whole range, so it has always got this one right
    printf("used_blocks after stabilize = %ju (expected 1)\n", test.used_blocks());
    assert(test.used_blocks() == 1);
    // Nothing must have been flushed - the journal alone has to reproduce the counters below
    assert(test.flusher()->get_queue_size());

    printf("restarting the blockstore (journal replay)\n");
    test.destroy_bs();
    test.init();
    uint64_t after_replay = test.used_blocks();
    printf("used_blocks after replay = %ju (expected 1)\n", after_replay);

    // Deleting the object must bring the counter back to zero, not below it
    printf("delete v4\n");
    op.opcode = BS_OP_DELETE;
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 4;
    op.offset = 0;
    op.len = 0;
    test.exec_op(&op);
    assert(op.retval == 0);
    uint64_t after_delete = test.used_blocks();
    uint64_t free_after_delete = test.free_block_count();
    printf("used_blocks after delete = %ju (expected 0), free_block_count = %ju (expected %ju)\n",
        after_delete, free_after_delete, block_count);

    assert(after_replay == 1);
    assert(after_delete == 0);
    assert(free_after_delete == block_count);

    free(op.buf);
}

// The same accounting rule for deletes. used_space counter must not underflow after a restart.
static void test_used_blocks_replay_delete_over_unstable_big_write()
{
    printf("\n-- test_used_blocks_replay_delete_over_unstable_big_write\n");

    bs_test_t test;
    test.default_cfg();
    test.init();
    printf("blockstore initialized\n");

    uint64_t block_count = test.dsk().block_count;
    assert(!test.used_blocks());

    blockstore_op_t op;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 128*1024);
    memset(op.buf, 0xAA, 128*1024);

    printf("write v1 0+128k (big, left unstable)\n");
    op.opcode = BS_OP_WRITE;
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 1;
    op.offset = 0;
    op.len = 128*1024;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    // An unstable big write owns a block but is not counted yet - that is what mark_stable() is for
    assert(!test.used_blocks());

    printf("delete v2\n");
    op.opcode = BS_OP_DELETE;
    op.version = 2;
    op.offset = 0;
    op.len = 0;
    test.exec_op(&op);
    assert(op.retval == 0);
    assert(!test.used_blocks());

    printf("restarting the blockstore (journal replay)\n");
    test.destroy_bs();
    test.init();
    uint64_t after_replay = test.used_blocks();
    uint64_t free_after_replay = test.free_block_count();
    printf("used_blocks after replay = %ju (expected 0), free_block_count = %ju (expected %ju)\n",
        after_replay, free_after_replay, block_count);
    assert(after_replay == 0);
    assert(free_after_replay == block_count);

    free(op.buf);
}

static void test_delete_over_ec_write()
{
    printf("\n-- test_delete_over_ec_write\n");

    bs_test_t test;
    test.default_cfg();
    test.init();
    printf("blockstore initialized\n");

    blockstore_op_t op;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 128*1024);
    memset(op.buf, 0xAA, 128*1024);

    printf("write v1 0+128k (big, stable)\n");
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 1;
    op.offset = 0;
    op.len = 128*1024;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    assert(test.used_blocks() > 0);

    printf("write v2 0+4k (big, unstable)\n");
    op.opcode = BS_OP_WRITE;
    op.version = 2;
    op.len = 4*1024;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    printf("delete v3 - should mark all previous versions stable\n");
    op.opcode = BS_OP_DELETE;
    op.version = 3;
    op.offset = 0;
    op.len = 0;
    test.exec_op(&op);
    assert(op.retval == 0);

    {
        auto dirty = test.find_dirty_entry(op.oid, 2);
        assert(dirty);
        assert(IS_STABLE(dirty->state));
    }

    printf("restarting the blockstore (journal replay)\n");
    test.destroy_bs();
    test.init();

    {
        auto dirty = test.find_dirty_entry(op.oid, 2);
        if (!dirty)
        {
            dirty = test.find_dirty_entry(op.oid, 3);
            assert(!dirty);
        }
        else
        {
            assert(IS_STABLE(dirty->state));
            dirty = test.find_dirty_entry(op.oid, 3);
            assert(IS_DELETE(dirty->state));
        }
    }

    free(op.buf);
}

static void test_delete_over_ec_write_unstable()
{
    printf("\n-- test_delete_over_ec_write_unstable\n");

    bs_test_t test;
    test.default_cfg();
    test.config["disable_data_fsync"] = "0";
    test.config["immediate_commit"] = "none";
    test.init();
    printf("blockstore initialized\n");

    blockstore_op_t op;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 128*1024);
    memset(op.buf, 0xAA, 128*1024);

    printf("write v1 0+128k (big, stable)\n");
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 1;
    op.offset = 0;
    op.len = 128*1024;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    printf("write v2 0+4k (big, unstable)\n");
    op.opcode = BS_OP_WRITE;
    op.version = 2;
    op.len = 4*1024;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    printf("delete v3 - should mark all previous versions stable, but only after sync\n");
    bool del_done = false;
    op.opcode = BS_OP_DELETE;
    op.version = 3;
    op.offset = 0;
    op.len = 0;
    op.callback = [&](blockstore_op_t *op)
    {
        del_done = true;
    };
    test.exec_op(&op);
    assert(op.retval == 0);

    {
        auto dirty = test.find_dirty_entry(op.oid, 3);
        assert(dirty);
        assert(!IS_SYNCED(dirty->state));
        assert(!IS_STABLE(dirty->state));
    }

    blockstore_op_t sync_op;
    sync_op.opcode = BS_OP_SYNC;
    test.exec_op(&sync_op);

    {
        auto dirty = test.find_dirty_entry(op.oid, 2);
        assert(!dirty);
        dirty = test.find_dirty_entry(op.oid, 3);
        assert(dirty);
        assert(IS_STABLE(dirty->state));
    }

    printf("restarting the blockstore (journal replay)\n");
    test.destroy_bs();
    test.init();

    {
        auto dirty = test.find_dirty_entry(op.oid, 2);
        if (!dirty)
        {
            dirty = test.find_dirty_entry(op.oid, 3);
            assert(!dirty);
        }
        else
        {
            assert(IS_STABLE(dirty->state));
            dirty = test.find_dirty_entry(op.oid, 3);
            assert(IS_DELETE(dirty->state));
        }
    }

    free(op.buf);
}

// Three journal writes are in flight at once and complete out of order: the newest first,
// then the middle one, and only then the oldest. An operation must not be acknowledged
// while a journal write submitted before it is still unfinished - a power outage right
// there would leave a hole in the journal in front of its entry, and recovery stops at the
// first hole, so the acknowledged operation would be lost.
static void test_journal_write_order()
{
    printf("\n-- test_journal_write_order\n");

    bs_test_t test;
    test.default_cfg();
    test.init();
    printf("blockstore initialized\n");

    uint64_t journal_start = test.dsk().journal_offset;
    uint64_t journal_end = test.dsk().journal_offset + test.dsk().journal_len;

    // Execute journal writes, but hold back their completions so that we can order them
    std::vector<ring_data_t*> journal_writes;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (sqe->fd == MOCK_DATA_FD && sqe->opcode == IORING_OP_WRITEV &&
            sqe->off >= journal_start && sqe->off < journal_end)
        {
            bool ok = test.data_disk->submit(sqe);
            assert(ok);
            journal_writes.push_back((ring_data_t*)sqe->user_data);
            return true;
        }
        return false;
    };

    // Full-block writes so that the data goes to the data area and the only journal write
    // of each operation is the one carrying its entry
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 128*1024);
    memset(buf, 0xAA, 128*1024);
    blockstore_op_t op[3];
    bool done[3] = { false, false, false };
    for (int i = 0; i < 3; i++)
    {
        op[i].opcode = BS_OP_WRITE;
        op[i].oid = { .inode = 1, .stripe = (uint64_t)i * 0x20000 };
        op[i].version = 1;
        op[i].offset = 0;
        op[i].len = 128*1024;
        op[i].buf = buf;
        op[i].callback = [&done, i](blockstore_op_t *op) { done[i] = true; };
        // One operation per batch, so that each entry lands in its own journal sector:
        // a sector with an unfinished write of its own can't be appended to
        test.bs->enqueue_op(&op[i]);
        for (int j = 0; j < 10 && journal_writes.size() < (size_t)i+1; j++)
            test.ringloop->loop();
    }
    printf("journal writes in flight: %zu\n", journal_writes.size());
    assert(journal_writes.size() == 3);
    assert(!done[0] && !done[1] && !done[2]);

    printf("completing the newest journal write\n");
    test.ringloop->mark_completed(journal_writes[2]);
    test.ringloop->loop();
    assert(!done[0] && !done[1] && !done[2]);

    printf("completing the middle one - the newest must still not be acknowledged\n");
    test.ringloop->mark_completed(journal_writes[1]);
    test.ringloop->loop();
    assert(!done[0]);
    assert(!done[1]);
    assert(!done[2]);

    printf("completing the oldest - now all three may be acknowledged\n");
    test.ringloop->mark_completed(journal_writes[0]);
    test.ringloop->loop();
    assert(done[0] && done[1] && done[2]);
    for (int i = 0; i < 3; i++)
        assert(op[i].retval == (int)op[i].len);

    test.sqe_handler = NULL;
    free(buf);
}

// open() marks the current journal sector as full so that the first entry starts a new
// one, and its offset is still zero at that point - it is a placeholder, not a real sector.
// The small write path used to flush that placeholder before moving on, which wrote a
// block of stale memory over the journal superblock at offset 0. That doesn't reset the
// journal - the store just refuses to start next time: "First entry of the journal is
// corrupt or unsupported", exit(1).
static void test_first_write_keeps_journal_superblock()
{
    printf("\n-- test_first_write_keeps_journal_superblock\n");

    bs_test_t test;
    test.default_cfg();
    // The placeholder sector is only flushed on the small write path
    test.config["disable_data_fsync"] = "0";
    test.config["immediate_commit"] = "none";
    // With the journal kept in memory the stray write happens to copy the superblock over
    // itself, because the placeholder points at the very first journal block. Without it
    // the source is an untouched sector buffer, and the superblock is really destroyed.
    test.config["inmemory_journal"] = "false";
    test.init();
    printf("blockstore initialized\n");

    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 128*1024);
    memset(buf, 0xAA, 128*1024);
    object_id oid = { .inode = 1, .stripe = 0 };

    // The object has to exist first: a write to a missing object becomes a big write
    // regardless of its length, and big writes don't go through the path in question
    printf("creating the object\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE;
    op.oid = oid;
    op.version = 1;
    op.offset = 0;
    op.len = 128*1024;
    op.buf = buf;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    op.opcode = BS_OP_SYNC;
    test.exec_op(&op);
    assert(op.retval == 0);
    op.opcode = BS_OP_STABLE;
    op.len = 1;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, sizeof(obj_ver_id));
    *((obj_ver_id*)op.buf) = (obj_ver_id){ .oid = oid, .version = 1 };
    test.exec_op(&op);
    assert(op.retval == 0);
    free(op.buf);

    printf("restarting the blockstore\n");
    test.destroy_bs();
    test.init();

    // Watch for writes landing on the journal superblock. Only the flusher may write it,
    // when it trims the journal - which can't happen during a single write.
    uint64_t superblock = test.dsk().journal_offset;
    bool superblock_written = false;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (sqe->fd == MOCK_DATA_FD && sqe->opcode == IORING_OP_WRITEV && sqe->off == superblock)
            superblock_written = true;
        // Let it be executed as usual
        return false;
    };

    printf("first small write after the restart\n");
    memset(buf, 0xBB, 4096);
    op.opcode = BS_OP_WRITE;
    op.oid = oid;
    op.version = 2;
    op.offset = 0;
    op.len = 4096;
    op.buf = buf;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    assert(!superblock_written);

    op.opcode = BS_OP_SYNC;
    test.exec_op(&op);
    assert(op.retval == 0);
    op.opcode = BS_OP_STABLE;
    op.len = 1;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, sizeof(obj_ver_id));
    *((obj_ver_id*)op.buf) = (obj_ver_id){ .oid = oid, .version = 2 };
    test.exec_op(&op);
    assert(op.retval == 0);
    free(op.buf);

    printf("restarting again - a corrupt superblock would refuse to start\n");
    test.sqe_handler = NULL;
    test.destroy_bs();
    test.init();

    assert(!superblock_written);

    blockstore_op_t rd;
    rd.opcode = BS_OP_READ;
    rd.oid = oid;
    rd.version = UINT64_MAX;
    rd.offset = 0;
    rd.len = 8192;
    rd.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 8192);
    memset(rd.buf, 0, 8192);
    test.exec_op(&rd);
    assert(rd.retval == (int)rd.len);
    assert(memcheck(rd.buf, 0xBB, 4096));
    assert(memcheck(rd.buf + 4096, 0xAA, 4096));
    free(rd.buf);
    free(buf);
}

// Reading a small write straight from the journal used to divide by zero when checksums
// are disabled. The dirty read path handed fulfill_read() a checksum pointer whenever the
// journal is not kept in memory, without checking that there are any checksums at all -
// and csum_block_size is zero in that case, so fulfill_read_push() divided by it.
static void test_read_journal_small_write_without_csums()
{
    printf("\n-- test_read_journal_small_write_without_csums\n");

    bs_test_t test;
    test.default_cfg();
    // default_cfg leaves data_csum_type unset, so checksums are off and csum_block_size is 0
    assert(test.config.find("data_csum_type") == test.config.end());
    // With the journal in memory the read is served from there and no checksum pointer is
    // passed at all, so it has to be read from disk to hit the path
    test.config["inmemory_journal"] = "false";
    test.init();
    printf("blockstore initialized\n");
    assert(!test.dsk().csum_block_size);

    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 128*1024);
    memset(buf, 0xAA, 128*1024);
    object_id oid = { .inode = 1, .stripe = 0 };

    // The object has to exist first: a write to a missing object becomes a big write
    // regardless of its length, and a big write goes to the data area, not the journal
    printf("creating the object\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE;
    op.oid = oid;
    op.version = 1;
    op.offset = 0;
    op.len = 128*1024;
    op.buf = buf;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    printf("small write, stays in the journal\n");
    memset(buf, 0xBB, 4096);
    op.opcode = BS_OP_WRITE;
    op.oid = oid;
    op.version = 2;
    op.offset = 0;
    op.len = 4096;
    op.buf = buf;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    printf("reading it back from the journal\n");
    blockstore_op_t rd;
    rd.opcode = BS_OP_READ;
    rd.oid = oid;
    rd.version = UINT64_MAX;
    rd.offset = 0;
    rd.len = 8192;
    rd.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 8192);
    memset(rd.buf, 0, 8192);
    test.exec_op(&rd);
    assert(rd.retval == (int)rd.len);
    assert(memcheck(rd.buf, 0xBB, 4096));
    assert(memcheck(rd.buf + 4096, 0xAA, 4096));
    free(rd.buf);
    free(buf);
}

// A read of a journal-resident small write with padded checksum blocks must hold
// a journal sector reference until the read completes, so that flush/trim can't
// reuse the sector while the read is still in flight.
static void test_padded_journal_read_pins_sector()
{
    printf("\n-- test_padded_journal_read_pins_sector\n");

    bs_test_t test;
    test.default_cfg();
    test.config["inmemory_journal"] = "0";
    test.config["data_csum_type"] = "crc32c";
    test.config["csum_block_size"] = "16384";
    test.init();

    object_id oid = { .inode = 1, .stripe = 0 };
    blockstore_op_t op = {};
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = oid;
    op.version = 1;
    op.offset = 0;
    op.len = 128*1024;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, op.len);
    memset(op.buf, 0xAA, op.len);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    test.force_compaction();

    // Small write stays in the journal
    memset(op.buf, 0xBB, 4096);
    op.version = 2;
    op.offset = 0;
    op.len = 4096;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    auto *de = test.find_dirty_entry(oid, 2);
    assert(de && de->journal_sector);
    uint64_t sector = de->journal_sector;
    assert(test.journal_sector_refs(sector) == 1);

    // Hold the padded journal read of v2
    ring_data_t *held_read = NULL;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (!held_read && sqe->fd == MOCK_DATA_FD && sqe->opcode == IORING_OP_READV &&
            sqe->off >= test.dsk().journal_offset &&
            sqe->off < test.dsk().journal_offset + test.dsk().journal_len)
        {
            bool ok = test.data_disk->submit(sqe);
            assert(ok);
            held_read = (ring_data_t*)sqe->user_data;
            return true;
        }
        return false;
    };
    blockstore_op_t read_op = {};
    read_op.opcode = BS_OP_READ;
    read_op.oid = oid;
    read_op.version = UINT64_MAX;
    read_op.offset = 0;
    read_op.len = 4096;
    read_op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, read_op.len);
    bool read_done = false;
    read_op.callback = [&](blockstore_op_t *op) { read_done = true; };
    test.bs->enqueue_op(&read_op);
    int iters = 0;
    while (!held_read)
    {
        test.ringloop->loop();
        assert(++iters < 100000);
    }
    assert(test.journal_sector_refs(sector) == 2);

    // Flush and trim while the read is still in flight: the read must keep the sector pinned
    test.force_compaction();
    assert(test.journal_sector_refs(sector) == 1);
    assert(test.journal_used_start() <= sector);

    // Release the read
    test.ringloop->mark_completed(held_read);
    iters = 0;
    while (!read_done)
    {
        test.ringloop->loop();
        assert(++iters < 100000);
    }
    test.sqe_handler = nullptr;
    assert(read_op.retval == (int)read_op.len);
    assert(memcheck(read_op.buf, 0xBB, 4096));
    assert(test.journal_sector_refs(sector) == 0);

    free(op.buf);
    free(read_op.buf);
}

// Everything below the newest big write of an object is dead and has to be dropped
// by the journal replay and not result in allocation conflicts.
static void test_replay_reused_block_of_deleted_object()
{
    printf("\n-- test_replay_reused_block_of_deleted_object\n");

    bs_test_t test;
    test.default_cfg();
    test.init();
    printf("blockstore initialized\n");

    object_id pin = { .inode = 1, .stripe = 0 };
    object_id victim = { .inode = 1, .stripe = 0x20000 };
    object_id reuser = { .inode = 1, .stripe = 0x40000 };
    uint32_t block_size = test.dsk().data_block_size;

    blockstore_op_t op;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, block_size);
    op.offset = 0;
    op.len = block_size;

    // An unstable write which is never flushed. It's the very first journal entry, so it pins
    // journal.used_start and keeps everything written after it from being trimmed away
    printf("write %jx:%jx v1 (unstable, pins the journal)\n", pin.inode, pin.stripe);
    op.opcode = BS_OP_WRITE;
    op.oid = pin;
    op.version = 1;
    memset(op.buf, 0xAA, op.len);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    printf("write %jx:%jx v1 (big)\n", victim.inode, victim.stripe);
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = victim;
    op.version = 1;
    memset(op.buf, 0xBB, op.len);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    auto victim_v1 = test.find_dirty_entry(victim, 1);
    assert(victim_v1);
    uint64_t freed_loc = victim_v1->location;

    // A small write in between is what later stops mark_stable() from erasing v1 on replay
    printf("write %jx:%jx v2 (small)\n", victim.inode, victim.stripe);
    op.version = 2;
    op.len = 4096;
    memset(op.buf, 0xCC, op.len);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    op.len = block_size;

    // The next big write goes into another block, and flushing it frees the first one
    printf("write %jx:%jx v3 (big) and flush, freeing block %ju\n",
        victim.inode, victim.stripe, freed_loc / block_size);
    op.version = 3;
    memset(op.buf, 0xDD, op.len);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    auto victim_v3 = test.find_dirty_entry(victim, 3);
    assert(victim_v3 && victim_v3->location != freed_loc);
    test.force_compaction();
    assert(!test.is_data_loc_used(freed_loc));

    // Left unstable on purpose: a flushed write would get its own clean_db entry, and the
    // version check would then filter the stale journal entry out on replay
    printf("write %jx:%jx v1 (unstable), it should reuse the freed block\n", reuser.inode, reuser.stripe);
    op.opcode = BS_OP_WRITE;
    op.oid = reuser;
    op.version = 1;
    memset(op.buf, 0xEE, op.len);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    auto reuser_v1 = test.find_dirty_entry(reuser, 1);
    assert(reuser_v1);
    assert(reuser_v1->location == freed_loc);

    // Deleting the victim removes its clean_db entry along with the version check which
    // used to hide its old big_writes from the journal replay
    printf("delete %jx:%jx and flush the deletion\n", victim.inode, victim.stripe);
    op.opcode = BS_OP_DELETE;
    op.oid = victim;
    op.version = 4;
    op.len = 0;
    test.exec_op(&op);
    assert(op.retval == 0);
    test.force_compaction();

    printf("restarting the blockstore (journal replay)\n");
    test.destroy_bs();
    test.init();

    // The block belongs to the reuser, not to the deleted object
    reuser_v1 = test.find_dirty_entry(reuser, 1);
    assert(reuser_v1);
    assert(reuser_v1->location == freed_loc);
    assert(test.is_data_loc_used(freed_loc));
    assert(!test.find_dirty_entry(victim, 1));
    assert(!test.find_dirty_entry(victim, 3));

    printf("reading %jx:%jx v1 back\n", reuser.inode, reuser.stripe);
    blockstore_op_t rd;
    rd.opcode = BS_OP_READ;
    rd.oid = reuser;
    rd.version = 1;
    rd.offset = 0;
    rd.len = block_size;
    rd.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, rd.len);
    test.exec_op(&rd);
    assert(rd.retval == (int)rd.len);
    assert(memcheck(rd.buf, 0xEE, rd.len));
    free(rd.buf);

    free(op.buf);
}

// A write of a version lower than an existing deletion is allowed, but the deletion has to be
// flushed first - so the blockstore submits a sync of its own and force-flushes the deletion when
// that sync completes. A sync submitted earlier may have already taken those writes over and still
// be in flight though, and then our own sync completes without syncing anything at all. Forcing a
// flush of a deletion which is still merely written aborted the flusher with
// "BUG: Unexpected dirty_entry ... unstable state during flush"
static void test_write_over_delete_with_concurrent_sync()
{
    printf("\n-- test_write_over_delete_with_concurrent_sync\n");

    bs_test_t test;
    test.default_cfg();
    // Writes have to be synced explicitly, otherwise there is nothing for two syncs to race over
    test.config["disable_data_fsync"] = "0";
    test.config["immediate_commit"] = "none";
    test.init();
    printf("blockstore initialized\n");

    object_id oid = { .inode = 1, .stripe = 0 };
    uint32_t block_size = test.dsk().data_block_size;
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, block_size);

    blockstore_op_t op;
    op.oid = oid;
    op.buf = buf;

    printf("write v1 (big)\n");
    op.opcode = BS_OP_WRITE_STABLE;
    op.version = 1;
    op.offset = 0;
    op.len = block_size;
    memset(buf, 0xAA, block_size);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    printf("delete v2 - it stays merely written until some sync acknowledges it\n");
    op.opcode = BS_OP_DELETE;
    op.version = 2;
    op.offset = 0;
    op.len = 0;
    test.exec_op(&op);
    assert(op.retval == 0);
    auto del = test.find_dirty_entry(oid, 2);
    assert(del && !IS_STABLE(del->state));

    // Hold back the data fsync so that the first sync stays in flight while it already
    // owns every unsynced write, the deletion included
    ring_data_t *held_fsync = NULL;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (!held_fsync && sqe->fd == MOCK_DATA_FD && sqe->opcode == IORING_OP_FSYNC)
        {
            bool ok = test.data_disk->submit(sqe);
            assert(ok);
            held_fsync = (ring_data_t*)sqe->user_data;
            return true;
        }
        return false;
    };

    printf("submitting a sync and holding it in flight\n");
    blockstore_op_t sync_op;
    bool sync_done = false;
    sync_op.opcode = BS_OP_SYNC;
    sync_op.buf = NULL;
    sync_op.callback = [&](blockstore_op_t *op) { sync_done = true; };
    test.bs->enqueue_op(&sync_op);
    for (int i = 0; i < 10 && !held_fsync; i++)
        test.ringloop->loop();
    assert(held_fsync);
    assert(!sync_done);

    // The blockstore renames this write internally and submits a sync of its own to get the
    // deletion into the journal. That sync finds nothing left to sync and finishes at once
    printf("write v1 again, over the deletion\n");
    blockstore_op_t wr;
    bool wr_done = false;
    wr.opcode = BS_OP_WRITE_STABLE;
    wr.oid = oid;
    wr.version = 1;
    wr.offset = 0;
    wr.len = block_size;
    wr.buf = buf;
    memset(buf, 0xBB, block_size);
    wr.callback = [&](blockstore_op_t *op) { wr_done = true; };
    test.bs->enqueue_op(&wr);
    for (int i = 0; i < 20 && !wr_done; i++)
        test.ringloop->loop();
    // It can't be done yet - the deletion under it isn't even synced
    assert(!wr_done);
    assert(!sync_done);

    printf("releasing the sync - the deletion becomes stable and is flushed\n");
    test.sqe_handler = NULL;
    test.ringloop->mark_completed(held_fsync);
    while (!wr_done)
        test.ringloop->loop();
    assert(sync_done);
    assert(sync_op.retval == 0);
    assert(wr.retval == (int)wr.len);
    assert(wr.version == 1);

    printf("reading it back\n");
    blockstore_op_t rd;
    rd.opcode = BS_OP_READ;
    rd.oid = oid;
    rd.version = 1;
    rd.offset = 0;
    rd.len = block_size;
    rd.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, rd.len);
    test.exec_op(&rd);
    assert(rd.retval == (int)rd.len);
    assert(memcheck(rd.buf, 0xBB, rd.len));
    free(rd.buf);

    free(buf);
}

// continue_sync() swaps the unsynced lists over to itself, but the entries it took only reach
// the SYNCED state later, in ack_sync(). A deletion arriving in between used to treat them as
// its own to forget: it erased them from dirty_db and decremented unstable_unsynced, and then
// the sync completed and looked those very entries up again - reading a dirty_db entry which
// wasn't there any more and decrementing the counter past zero
static void test_delete_while_sync_in_flight()
{
    printf("\n-- test_delete_while_sync_in_flight\n");

    bs_test_t test;
    test.default_cfg();
    test.config["disable_data_fsync"] = "0";
    test.config["immediate_commit"] = "none";
    test.init();
    printf("blockstore initialized\n");

    object_id oid = { .inode = 1, .stripe = 0 };
    uint32_t block_size = test.dsk().data_block_size;
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, block_size);
    memset(buf, 0xAA, block_size);

    blockstore_op_t op;
    op.oid = oid;
    op.buf = buf;

    printf("creating the object\n");
    op.opcode = BS_OP_WRITE;
    op.version = 1;
    op.offset = 0;
    op.len = block_size;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    op.opcode = BS_OP_SYNC;
    test.exec_op(&op);
    assert(op.retval == 0);

    printf("small write v2, left unsynced\n");
    op.opcode = BS_OP_WRITE;
    op.version = 2;
    op.offset = 4096;
    op.len = 4096;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    // Hold journal sector writes so that the sync below can't finish
    uint64_t journal_start = test.dsk().journal_offset;
    uint64_t journal_end = journal_start + test.dsk().journal_len;
    std::vector<ring_data_t*> held;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (sqe->fd == MOCK_DATA_FD && sqe->opcode == IORING_OP_WRITEV &&
            sqe->off >= journal_start && sqe->off < journal_end)
        {
            bool ok = test.data_disk->submit(sqe);
            assert(ok);
            held.push_back((ring_data_t*)sqe->user_data);
            return true;
        }
        return false;
    };

    printf("starting a sync and holding it in flight - it now owns v2\n");
    blockstore_op_t sync_op;
    bool sync_done = false;
    sync_op.opcode = BS_OP_SYNC;
    sync_op.buf = NULL;
    sync_op.callback = [&](blockstore_op_t *op) { sync_done = true; };
    test.bs->enqueue_op(&sync_op);
    for (int i = 0; i < 20 && !held.size(); i++)
        test.ringloop->loop();
    assert(held.size() > 0);
    assert(!sync_done);

    printf("deleting the object while that sync is still in flight\n");
    blockstore_op_t del;
    bool del_done = false;
    del.opcode = BS_OP_DELETE;
    del.oid = oid;
    del.version = 3;
    del.offset = 0;
    del.len = 0;
    del.buf = NULL;
    del.callback = [&](blockstore_op_t *op) { del_done = true; };
    test.bs->enqueue_op(&del);
    for (int i = 0; i < 20 && !del_done; i++)
        test.ringloop->loop();

    printf("releasing the held journal writes\n");
    test.sqe_handler = nullptr;
    for (auto *d: held)
        test.ringloop->mark_completed(d);
    while (!del_done || !sync_done)
        test.ringloop->loop();
    assert(sync_op.retval == 0);
    assert(del.retval == 0);

    printf("the object is gone\n");
    blockstore_op_t rd;
    rd.opcode = BS_OP_READ;
    rd.oid = oid;
    rd.version = UINT64_MAX;
    rd.offset = 0;
    rd.len = block_size;
    rd.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, rd.len);
    test.exec_op(&rd);
    assert(rd.retval == -ENOENT);
    free(rd.buf);

    free(buf);
}


// Peering rolls back the versions which didn't reach a quorum, and the client may well have
// written something newer in the meantime which isn't synced yet. A rollback can only be
// journaled after the versions it discards reach the journal themselves, so the blockstore
// syncs them first - but it used to look for them among the versions *below* the rollback
// point, the way stabilization does, find nothing there and wait for a sync that nobody
// was ever going to start
static void test_rollback_over_unsynced_write()
{
    printf("\n-- test_rollback_over_unsynced_write\n");

    bs_test_t test;
    test.default_cfg();
    // Writes are only journaled on an explicit sync here, which is what makes the rollback
    // wait for one
    test.config["disable_data_fsync"] = "0";
    test.config["immediate_commit"] = "none";
    test.init();
    printf("blockstore initialized\n");

    object_id oid = { .inode = 1, .stripe = 0 };
    uint32_t block_size = test.dsk().data_block_size;
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, block_size);

    blockstore_op_t op;
    op.oid = oid;
    op.buf = buf;

    printf("write v1 (unstable) and sync it\n");
    op.opcode = BS_OP_WRITE;
    op.version = 1;
    op.offset = 0;
    op.len = block_size;
    memset(buf, 0xAA, block_size);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    op.opcode = BS_OP_SYNC;
    test.exec_op(&op);
    assert(op.retval == 0);

    printf("write v2 (unstable), leaving it unsynced\n");
    op.opcode = BS_OP_WRITE;
    op.version = 2;
    op.offset = 4096;
    op.len = 4096;
    memset(buf, 0xBB, 4096);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    assert(!IS_SYNCED(test.find_dirty_entry(oid, 2)->state));

    printf("roll back to v1 - the store has to sync v2 on its own first\n");
    blockstore_op_t rb;
    bool rb_done = false;
    rb.opcode = BS_OP_ROLLBACK;
    rb.len = 1;
    rb.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, sizeof(obj_ver_id));
    *((obj_ver_id*)rb.buf) = (obj_ver_id){ .oid = oid, .version = 1 };
    rb.callback = [&](blockstore_op_t *op) { rb_done = true; };
    test.bs->enqueue_op(&rb);
    for (int i = 0; i < 1000 && !rb_done; i++)
        test.ringloop->loop();
    assert(rb_done);
    assert(rb.retval == 0);
    free(rb.buf);

    // v2 is gone, v1 is what the object holds now
    assert(!test.find_dirty_entry(oid, 2));
    printf("reading it back\n");
    blockstore_op_t rd;
    rd.opcode = BS_OP_READ;
    rd.oid = oid;
    rd.version = UINT64_MAX;
    rd.offset = 0;
    rd.len = block_size;
    rd.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, rd.len);
    test.exec_op(&rd);
    assert(rd.retval == (int)rd.len);
    assert(rd.version == 1);
    assert(memcheck(rd.buf, 0xAA, block_size));
    free(rd.buf);

    free(buf);
}

// After recent changes, v1 store began to crash sometimes with:
// v1/journal.cpp:148: Assertion `!journal.sector_info[journal.cur_sector].dirty' failed.
// This is because entry_fits() should be used for checks, not just space check.
static void test_delete_after_append_to_flying_journal_sector()
{
    printf("\n-- test_delete_after_append_to_flying_journal_sector\n");

    bs_test_t test;
    test.default_cfg();
    test.config["disable_data_fsync"] = "0";
    test.config["immediate_commit"] = "none";
    test.init();
    printf("blockstore initialized\n");

    // The object which fills the journal sector, and a separate one to delete - deleting the
    // first one would drop its own unsynced entries and get in the way of what's being tested
    object_id oid = { .inode = 1, .stripe = 0 };
    object_id victim = { .inode = 1, .stripe = 0x20000 };
    uint32_t block_size = test.dsk().data_block_size;
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, block_size);
    memset(buf, 0xAA, block_size);

    blockstore_op_t op;
    op.oid = oid;
    op.buf = buf;

    printf("creating both objects\n");
    op.opcode = BS_OP_WRITE;
    op.version = 1;
    op.offset = 0;
    op.len = block_size;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    op.oid = victim;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    op.oid = oid;
    op.opcode = BS_OP_SYNC;
    test.exec_op(&op);
    assert(op.retval == 0);

    // A small write puts an entry into the current journal sector and leaves it dirty
    printf("small write v2 - the journal sector becomes dirty\n");
    op.opcode = BS_OP_WRITE;
    op.version = 2;
    op.offset = 4096;
    op.len = 4096;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    // Hold journal sector writes so that the sector below stays in flight
    uint64_t journal_start = test.dsk().journal_offset;
    uint64_t journal_end = journal_start + test.dsk().journal_len;
    std::vector<ring_data_t*> held;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (sqe->fd == MOCK_DATA_FD && sqe->opcode == IORING_OP_WRITEV &&
            sqe->off >= journal_start && sqe->off < journal_end)
        {
            bool ok = test.data_disk->submit(sqe);
            assert(ok);
            held.push_back((ring_data_t*)sqe->user_data);
            return true;
        }
        return false;
    };

    // A sync and one more small write in the same batch: the sync hands the sector to the ring
    // and the write appends to it right after, before <written> is set
    printf("sync + small write v3 in one batch - v3 lands in the sector already given to the ring\n");
    blockstore_op_t sync_op, wr3;
    bool sync_done = false, wr3_done = false;
    sync_op.opcode = BS_OP_SYNC;
    sync_op.buf = NULL;
    sync_op.callback = [&](blockstore_op_t *op) { sync_done = true; };
    wr3.opcode = BS_OP_WRITE;
    wr3.oid = oid;
    wr3.version = 3;
    wr3.offset = 8192;
    wr3.len = 4096;
    wr3.buf = buf;
    wr3.callback = [&](blockstore_op_t *op) { wr3_done = true; };
    test.bs->enqueue_op(&sync_op);
    test.bs->enqueue_op(&wr3);
    for (int i = 0; i < 10 && !held.size(); i++)
        test.ringloop->loop();
    assert(held.size() > 0);
    assert(!sync_done);

    // Now the sector is dirty, written and still being flushed, and it has room to spare -
    // exactly the state dequeue_del() used to misread
    printf("deleting the other object while that sector is still in flight\n");
    blockstore_op_t del;
    bool del_done = false;
    del.opcode = BS_OP_DELETE;
    del.oid = victim;
    del.version = 2;
    del.offset = 0;
    del.len = 0;
    del.buf = NULL;
    del.callback = [&](blockstore_op_t *op) { del_done = true; };
    test.bs->enqueue_op(&del);
    for (int i = 0; i < 20 && !del_done; i++)
        test.ringloop->loop();

    printf("releasing the held journal writes\n");
    test.sqe_handler = nullptr;
    for (auto *d: held)
        test.ringloop->mark_completed(d);
    while (!del_done || !sync_done || !wr3_done)
        test.ringloop->loop();
    assert(del.retval == 0);
    assert(wr3.retval == (int)wr3.len);
    assert(sync_op.retval == 0);

    free(buf);
}

// A big write is only journaled when a sync reaches its journaling phase, long after the write
// itself was acknowledged. A deletion of the same object arriving in between is journaled right
// away, so its entry ends up in front of the big write - and journal replay then takes that big
// write for a new write over the deletion, resurrecting the object. If the object is written
// again after the deletion is flushed, both incarnations get version 1 and the same data block,
// and the replay aborts with "big_write journal_entry was allocated over another object"
static void test_delete_over_big_write_in_flying_sync()
{
    printf("\n-- test_delete_over_big_write_in_flying_sync\n");

    bs_test_t test;
    test.default_cfg();
    // Big writes are only journaled by a sync in this mode
    test.config["disable_data_fsync"] = "0";
    test.config["immediate_commit"] = "none";
    test.init();
    printf("blockstore initialized\n");

    object_id oid = { .inode = 1, .stripe = 0 };
    uint32_t block_size = test.dsk().data_block_size;
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, block_size);

    blockstore_op_t op;
    op.oid = oid;
    op.buf = buf;

    printf("write v1 (big) - its data is on the disk, its journal entry is not\n");
    op.opcode = BS_OP_WRITE_STABLE;
    op.version = 1;
    op.offset = 0;
    op.len = block_size;
    memset(buf, 0xAA, block_size);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    // Hold the data fsync so that the sync stays in its first phase: it has already taken the
    // big write over, but hasn't written its journal entry yet
    ring_data_t *held_fsync = NULL;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (!held_fsync && sqe->fd == MOCK_DATA_FD && sqe->opcode == IORING_OP_FSYNC)
        {
            bool ok = test.data_disk->submit(sqe);
            assert(ok);
            held_fsync = (ring_data_t*)sqe->user_data;
            return true;
        }
        return false;
    };

    printf("submitting a sync and holding it in flight\n");
    blockstore_op_t sync_op;
    bool sync_done = false;
    sync_op.opcode = BS_OP_SYNC;
    sync_op.buf = NULL;
    sync_op.callback = [&](blockstore_op_t *op) { sync_done = true; };
    test.bs->enqueue_op(&sync_op);
    for (int i = 0; i < 10 && !held_fsync; i++)
        test.ringloop->loop();
    assert(held_fsync);
    assert(!sync_done);

    printf("deleting the object while that sync is in flight\n");
    blockstore_op_t del;
    bool del_done = false;
    del.opcode = BS_OP_DELETE;
    del.oid = oid;
    del.version = 2;
    del.offset = 0;
    del.len = 0;
    del.buf = NULL;
    del.callback = [&](blockstore_op_t *op) { del_done = true; };
    test.bs->enqueue_op(&del);
    for (int i = 0; i < 20 && !del_done; i++)
        test.ringloop->loop();
    // The deletion must not get into the journal in front of the big write
    assert(!del_done);

    printf("releasing the sync\n");
    test.sqe_handler = NULL;
    test.ringloop->mark_completed(held_fsync);
    while (!sync_done || !del_done)
        test.ringloop->loop();
    assert(sync_op.retval == 0);
    assert(del.retval == 0);

    printf("syncing the deletion into the journal\n");
    blockstore_op_t sync2;
    sync2.opcode = BS_OP_SYNC;
    sync2.buf = NULL;
    test.exec_op(&sync2);
    assert(sync2.retval == 0);

    printf("restarting the blockstore (journal replay)\n");
    test.destroy_bs();
    test.init();

    printf("the object must still be deleted\n");
    blockstore_op_t rd;
    rd.opcode = BS_OP_READ;
    rd.oid = oid;
    rd.version = UINT64_MAX;
    rd.offset = 0;
    rd.len = block_size;
    rd.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, rd.len);
    test.exec_op(&rd);
    assert(rd.retval == -ENOENT);
    free(rd.buf);

    free(buf);
}

// continue_sync() takes the unsynced writes over into its own state as soon as it starts. A
// second sync running at the same time used to find both lists empty, decide there was nothing
// to sync and report success at once - so a client which wrote, then synced, then got an "ok"
// could still lose that write to a power outage, because the write was only in the hands of the
// first sync, which hadn't finished yet
static void test_second_sync_waits_for_the_first()
{
    printf("\n-- test_second_sync_waits_for_the_first\n");

    bs_test_t test;
    test.default_cfg();
    // Writes have to be synced explicitly, otherwise there is nothing for two syncs to race over
    test.config["disable_data_fsync"] = "0";
    test.config["immediate_commit"] = "none";
    test.init();
    printf("blockstore initialized\n");

    object_id oid = { .inode = 1, .stripe = 0 };
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 4096);

    printf("write v1 (small, unsynced)\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = oid;
    op.version = 1;
    op.offset = 0;
    op.len = 4096;
    op.buf = buf;
    memset(buf, 0xAA, 4096);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    // Hold the journal fsync so that the first sync stays in flight after it has already
    // taken the write over
    ring_data_t *held_fsync = NULL;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (!held_fsync && sqe->fd == MOCK_DATA_FD && sqe->opcode == IORING_OP_FSYNC)
        {
            bool ok = test.data_disk->submit(sqe);
            assert(ok);
            held_fsync = (ring_data_t*)sqe->user_data;
            return true;
        }
        return false;
    };

    printf("submitting the first sync and holding it in flight\n");
    blockstore_op_t sync1;
    bool sync1_done = false;
    sync1.opcode = BS_OP_SYNC;
    sync1.buf = NULL;
    sync1.callback = [&](blockstore_op_t *op) { sync1_done = true; };
    test.bs->enqueue_op(&sync1);
    for (int i = 0; i < 20 && !held_fsync; i++)
        test.ringloop->loop();
    assert(held_fsync);
    assert(!sync1_done);

    printf("submitting the second sync - it must not report success on its own\n");
    blockstore_op_t sync2;
    bool sync2_done = false;
    sync2.opcode = BS_OP_SYNC;
    sync2.buf = NULL;
    sync2.callback = [&](blockstore_op_t *op) { sync2_done = true; };
    test.bs->enqueue_op(&sync2);
    for (int i = 0; i < 20 && !sync2_done; i++)
        test.ringloop->loop();
    assert(!sync2_done);
    assert(!sync1_done);

    printf("releasing the first sync\n");
    test.sqe_handler = NULL;
    test.ringloop->mark_completed(held_fsync);
    while (!sync1_done || !sync2_done)
        test.ringloop->loop();
    assert(sync1.retval == 0);
    assert(sync2.retval == 0);

    free(buf);
}

// An operation which appends its entry to a journal sector another operation has already queued
// in the same batch has to wait for that operation's journal data write too. The data lies behind
// our entry on the disk and recovery stops at the first hole in the journal, so completing before
// it is durable let an acknowledged deletion disappear together with the unfinished write in
// front of it
static void test_ack_waits_for_earlier_journal_data()
{
    printf("\n-- test_ack_waits_for_earlier_journal_data\n");

    bs_test_t test;
    test.default_cfg();
    test.init();
    printf("blockstore initialized\n");

    object_id victim = { .inode = 1, .stripe = 0 };
    object_id other = { .inode = 1, .stripe = 0x20000 };
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 8192);
    memset(buf, 0xAA, 8192);

    printf("create both objects - a write to an object which doesn't exist yet is a big one,\n"
        "and a big write puts its data on the data device instead of into the journal\n");
    blockstore_op_t pre;
    pre.opcode = BS_OP_WRITE_STABLE;
    pre.oid = victim;
    pre.version = 1;
    pre.offset = 0;
    pre.len = 4096;
    pre.buf = buf;
    test.exec_op(&pre);
    assert(pre.retval == (int)pre.len);
    pre.oid = other;
    test.exec_op(&pre);
    assert(pre.retval == (int)pre.len);

    // Hold the journal data write of the small write below - it is the only 8 KB write there is
    ring_data_t *held_data = NULL;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (!held_data && sqe->fd == MOCK_DATA_FD && sqe->opcode == IORING_OP_WRITEV &&
            ((iovec*)sqe->addr)[0].iov_len == 8192)
        {
            bool ok = test.data_disk->submit(sqe);
            assert(ok);
            held_data = (ring_data_t*)sqe->user_data;
            return true;
        }
        return false;
    };

    printf("submitting a small write and a deletion in the same batch\n");
    blockstore_op_t wr;
    bool wr_done = false;
    wr.opcode = BS_OP_WRITE_STABLE;
    wr.oid = other;
    wr.version = 2;
    wr.offset = 0;
    wr.len = 8192;
    wr.buf = buf;
    wr.callback = [&](blockstore_op_t *op) { wr_done = true; };
    blockstore_op_t del;
    bool del_done = false;
    del.opcode = BS_OP_DELETE;
    del.oid = victim;
    del.version = 2;
    del.offset = 0;
    del.len = 0;
    del.buf = NULL;
    del.callback = [&](blockstore_op_t *op) { del_done = true; };
    // Both have to reach the queue before the event loop runs, so that their entries end up
    // in the same journal sector
    test.bs->enqueue_op(&wr);
    test.bs->enqueue_op(&del);
    for (int i = 0; i < 20 && !held_data; i++)
        test.ringloop->loop();
    assert(held_data);
    // Let the journal sector write - which did complete - be processed
    for (int i = 0; i < 20; i++)
        test.ringloop->loop();
    // The deletion's entry is in front of the held data on the disk, but recovery would never
    // get to it, so it must not be acknowledged yet
    assert(!del_done);
    assert(!wr_done);

    printf("releasing the journal data write\n");
    test.sqe_handler = NULL;
    test.ringloop->mark_completed(held_data);
    while (!wr_done || !del_done)
        test.ringloop->loop();
    assert(wr.retval == (int)wr.len);
    assert(del.retval == 0);

    free(buf);
}

// Whatever the journal replay reads may still be sitting in the volatile write cache: the
// instance which wrote it is gone, so nothing is going to flush it any more and a sync finds
// nothing of its own to sync. Recovery has to make the state it recovered durable itself
static void test_recovered_state_is_made_durable()
{
    printf("\n-- test_recovered_state_is_made_durable\n");

    bs_test_t test;
    test.default_cfg();
    // A volatile write cache is what makes the difference here
    test.config["disable_data_fsync"] = "0";
    test.config["immediate_commit"] = "none";
    test.init();
    printf("blockstore initialized\n");

    object_id oid = { .inode = 1, .stripe = 0 };
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 4096);
    memset(buf, 0xAA, 4096);

    printf("create the object first - a write to an object which doesn't exist yet is a big one\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = oid;
    op.version = 1;
    op.offset = 0;
    op.len = 4096;
    op.buf = buf;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    blockstore_op_t sync0;
    sync0.opcode = BS_OP_SYNC;
    sync0.buf = NULL;
    test.exec_op(&sync0);
    assert(sync0.retval == 0);

    printf("write v2 (small, journaled)\n");
    memset(buf, 0xBB, 4096);
    op.version = 2;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    // Let the sync write the journal sector out, but never let anything fsync
    bool held_fsync = false;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (sqe->fd == MOCK_DATA_FD && sqe->opcode == IORING_OP_FSYNC)
        {
            held_fsync = true;
            return true;
        }
        return false;
    };
    printf("syncing, but holding the journal fsync back\n");
    blockstore_op_t sync;
    bool sync_done = false;
    sync.opcode = BS_OP_SYNC;
    sync.buf = NULL;
    sync.callback = [&](blockstore_op_t *op) { sync_done = true; };
    test.bs->enqueue_op(&sync);
    for (int i = 0; i < 20 && !held_fsync; i++)
        test.ringloop->loop();
    assert(held_fsync);
    assert(!sync_done);

    printf("restarting as if the process had died before the fsync\n");
    test.sqe_handler = NULL;
    test.destroy_bs();
    test.ringloop->reset();
    test.init();

    printf("now the power goes away - the volatile cache is lost\n");
    test.data_disk->discard_buffers(true, 0);
    test.destroy_bs();
    test.ringloop->reset();
    test.init();

    printf("the recovered write must still be there\n");
    fflush(stdout);
    blockstore_op_t rd;
    rd.opcode = BS_OP_READ;
    rd.oid = oid;
    rd.version = UINT64_MAX;
    rd.offset = 0;
    rd.len = 4096;
    rd.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, rd.len);
    test.exec_op(&rd);
    assert(rd.retval == (int)rd.len);
    assert(memcheck(rd.buf, 0xBB, 4096));
    free(rd.buf);

    free(buf);
}

// With immediate_commit=none an operation only pre-fills its journal entry and leaves the sector
// to be written out by a later sync. If a sync in the same batch has already queued that sector
// for writing, the entry goes to the disk with that write anyway - but the sector used to be left
// dirty, and then the next operation to write it out queued a second write of the very same
// sector while the first one was still in flight
static void test_no_double_submit_of_journal_sector()
{
    printf("\n-- test_no_double_submit_of_journal_sector\n");

    bs_test_t test;
    test.default_cfg();
    // Sectors are only written out by a sync in this mode
    test.config["disable_data_fsync"] = "0";
    test.config["immediate_commit"] = "none";
    test.init();
    printf("blockstore initialized\n");

    object_id oid = { .inode = 1, .stripe = 0 };
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 8192);
    memset(buf, 0xAA, 8192);

    blockstore_op_t op;
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = oid;
    op.buf = buf;
    op.offset = 0;

    printf("create the object - a write to an object which doesn't exist yet is a big one\n");
    op.version = 1;
    op.len = 8192;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    blockstore_op_t sync0;
    sync0.opcode = BS_OP_SYNC;
    sync0.buf = NULL;
    test.exec_op(&sync0);
    assert(sync0.retval == 0);

    printf("write v2 (small) - it only pre-fills its entry, leaving the sector dirty\n");
    op.version = 2;
    memset(buf, 0xBB, 8192);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    // Hold every journal sector write in flight and watch for a second write of the same one.
    // Journal data writes of the small writes below are 8 KB, so they don't look like a sector
    // write, and the journal superblock at offset 0 is written by trimming, not by us
    uint64_t jstart = test.dsk().journal_offset, jlen = test.dsk().journal_len;
    uint64_t jblock = test.dsk().journal_block_size;
    std::map<uint64_t, int> inflight_sectors;
    std::vector<ring_data_t*> held;
    bool submitted_twice = false;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (sqe->fd == MOCK_DATA_FD && sqe->opcode == IORING_OP_WRITEV &&
            ((iovec*)sqe->addr)[0].iov_len == jblock &&
            sqe->off > jstart && sqe->off < jstart+jlen)
        {
            if (inflight_sectors[sqe->off]++ > 0)
                submitted_twice = true;
            bool ok = test.data_disk->submit(sqe);
            assert(ok);
            held.push_back((ring_data_t*)sqe->user_data);
            return true;
        }
        return false;
    };

    printf("a sync and a write v3 in the same batch - the sync queues the sector, v3 appends to it\n");
    blockstore_op_t sync1;
    bool sync1_done = false;
    sync1.opcode = BS_OP_SYNC;
    sync1.buf = NULL;
    sync1.callback = [&](blockstore_op_t *op) { sync1_done = true; };
    blockstore_op_t wr3;
    bool wr3_done = false;
    wr3.opcode = BS_OP_WRITE_STABLE;
    wr3.oid = oid;
    wr3.version = 3;
    wr3.offset = 0;
    wr3.len = 8192;
    wr3.buf = buf;
    wr3.callback = [&](blockstore_op_t *op) { wr3_done = true; };
    test.bs->enqueue_op(&sync1);
    test.bs->enqueue_op(&wr3);
    test.ringloop->loop();
    assert(held.size() == 1);
    assert(!sync1_done);

    printf("write v4 - it must not queue a second write of the sector held above\n");
    blockstore_op_t wr4;
    bool wr4_done = false;
    wr4.opcode = BS_OP_WRITE_STABLE;
    wr4.oid = oid;
    wr4.version = 4;
    wr4.offset = 0;
    wr4.len = 8192;
    wr4.buf = buf;
    wr4.callback = [&](blockstore_op_t *op) { wr4_done = true; };
    test.bs->enqueue_op(&wr4);
    for (int i = 0; i < 20 && !wr4_done; i++)
        test.ringloop->loop();
    assert(!submitted_twice);

    printf("releasing the held journal writes\n");
    test.sqe_handler = NULL;
    for (auto *data: held)
        test.ringloop->mark_completed(data);
    held.clear();
    while (!sync1_done || !wr3_done || !wr4_done)
        test.ringloop->loop();
    assert(sync1.retval == 0);
    assert(wr3.retval == (int)wr3.len);
    assert(wr4.retval == (int)wr4.len);
    assert(!submitted_twice);

    free(buf);
}

static void test_rollback_over_stable_write()
{
    printf("\n-- test_rollback_over_stable_write\n");

    bs_test_t test;
    test.default_cfg();
    test.config["disable_data_fsync"] = "0";
    test.config["immediate_commit"] = "none";
    test.init();
    printf("blockstore initialized\n");

    object_id oid = { .inode = 1, .stripe = 0 };
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 4096);

    blockstore_op_t op;
    op.oid = oid;
    op.buf = buf;

    printf("write v1\n");
    op.opcode = BS_OP_WRITE;
    op.version = 1;
    op.offset = 0;
    op.len = 4096;
    memset(buf, 0xAA, 4096);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    printf("write v2\n");
    op.opcode = BS_OP_WRITE;
    op.version = 2;
    op.offset = 0;
    op.len = 4096;
    memset(buf, 0xEF, 4096);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    // commit v2
    printf("sync+stabilize v2\n");
    op.opcode = BS_OP_SYNC;
    test.exec_op(&op);
    assert(op.retval == 0);
    blockstore_op_t st;
    st.opcode = BS_OP_STABLE;
    st.len = 1;
    st.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, sizeof(obj_ver_id));
    *((obj_ver_id*)st.buf) = (obj_ver_id){ .oid = oid, .version = 2 };
    test.exec_op(&st);
    assert(st.retval == 0);

    printf("try to roll back to v1 - should complete with EBUSY\n");
    st.opcode = BS_OP_ROLLBACK;
    *((obj_ver_id*)st.buf) = (obj_ver_id){ .oid = oid, .version = 1 };
    test.exec_op(&st);
    assert(st.retval == -EBUSY);
    printf("...got EBUSY\n");

    free(st.buf);
    free(buf);
}

// LIST hides a stable deletion, so peering sees only the unstable write above it and rolls the
// object back to 0. That has to succeed, while a stable write above the target is still refused
static void test_rollback_over_stable_delete()
{
    printf("\n-- test_rollback_over_stable_delete\n");

    bs_test_t test;
    test.default_cfg();
    test.init();

    object_id oid = { .inode = 1, .stripe = 0 };
    uint32_t block_size = test.dsk().data_block_size;
    blockstore_op_t op;
    op.oid = oid;
    op.offset = 0;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, block_size);
    memset(op.buf, 0xAA, block_size);

    printf("write v1 and flush it\n");
    op.opcode = BS_OP_WRITE_STABLE;
    op.version = 1;
    op.len = block_size;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    test.force_compaction();

    printf("delete v2 - stable at once, not flushed\n");
    op.opcode = BS_OP_DELETE;
    op.version = 2;
    test.exec_op(&op);
    assert(op.retval == 0);
    assert(test.find_dirty_entry(oid, 2) && IS_STABLE(test.find_dirty_entry(oid, 2)->state));

    printf("write v3, left unstable\n");
    op.opcode = BS_OP_WRITE;
    op.version = 3;
    op.len = block_size;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    blockstore_op_t ls = {};
    ls.opcode = BS_OP_LIST;
    test.exec_op(&ls);
    printf("list: %jd versions, %ju stable\n", ls.retval, ls.version);
    assert(ls.retval == 1 && ls.version == 0);
    assert((((obj_ver_id*)ls.buf)[0] == (obj_ver_id){ .oid = oid, .version = 3 }));
    free(ls.buf);

    printf("roll back to v0\n");
    blockstore_op_t rb;
    rb.opcode = BS_OP_ROLLBACK;
    rb.len = 1;
    rb.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, sizeof(obj_ver_id));
    *((obj_ver_id*)rb.buf) = (obj_ver_id){ .oid = oid, .version = 0 };
    test.exec_op(&rb);
    printf("rollback: %jd\n", rb.retval);
    assert(rb.retval == 0);

    blockstore_op_t rd;
    rd.opcode = BS_OP_READ;
    rd.oid = oid;
    rd.offset = 0;
    rd.len = block_size;
    rd.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, block_size);
    for (int pass = 0; pass < 2; pass++)
    {
        printf("%s: v3 is gone, the object is deleted\n", pass ? "after restart" : "before restart");
        assert(!test.find_dirty_entry(oid, 3));
        assert(test.find_dirty_entry(oid, 2) && IS_STABLE(test.find_dirty_entry(oid, 2)->state));
        ls = {};
        ls.opcode = BS_OP_LIST;
        test.exec_op(&ls);
        assert(ls.retval == 0);
        free(ls.buf);
        rd.version = UINT64_MAX;
        test.exec_op(&rd);
        assert(rd.retval == -ENOENT);
        if (!pass)
        {
            test.destroy_bs();
            test.init();
        }
    }

    printf("stable write v4 over the deletion: rollback to v0 must fail with EBUSY\n");
    op.opcode = BS_OP_WRITE;
    op.version = 4;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    rb.opcode = BS_OP_STABLE;
    *((obj_ver_id*)rb.buf) = (obj_ver_id){ .oid = oid, .version = 4 };
    test.exec_op(&rb);
    assert(rb.retval == 0);
    rb.opcode = BS_OP_ROLLBACK;
    *((obj_ver_id*)rb.buf) = (obj_ver_id){ .oid = oid, .version = 0 };
    test.exec_op(&rb);
    assert(rb.retval == -EBUSY);
    rd.version = UINT64_MAX;
    test.exec_op(&rd);
    assert(rd.retval == (int)rd.len && rd.version == 4);
    assert(memcheck(rd.buf, 0xAA, rd.len));

    free(rd.buf);
    free(rb.buf);
    free(op.buf);
}

// A deletion takes the preceding unsynced writes of the object over: it drops them from the
// unsynced lists and erases them from the journal, because from that moment the only thing on
// the disk accounting for them is the deletion itself. A sync submitted while the deletion is
// still in flight must therefore wait for it - otherwise it finds nothing left to sync, reports
// success, and a power outage then takes away both the deletion and the writes it swallowed,
// leaving the object at a version older than the one the sync acknowledged
static void test_sync_waits_for_delete_taking_over_unsynced()
{
    printf("\n-- test_sync_waits_for_delete_taking_over_unsynced\n");

    bs_test_t test;
    test.default_cfg();
    // Writes are only durable after an explicit sync here
    test.config["disable_data_fsync"] = "0";
    test.config["immediate_commit"] = "none";
    test.init();
    printf("blockstore initialized\n");

    object_id oid = { .inode = 1, .stripe = 0 };
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 4096);

    printf("write v1 and make it durable\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = oid;
    op.version = 1;
    op.offset = 0;
    op.len = 4096;
    op.buf = buf;
    memset(buf, 0xAA, 4096);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    blockstore_op_t sync0;
    sync0.opcode = BS_OP_SYNC;
    sync0.buf = NULL;
    test.exec_op(&sync0);
    assert(sync0.retval == 0);

    printf("write v2 (acknowledged, but unsynced)\n");
    memset(buf, 0xBB, 4096);
    op.version = 2;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    printf("submitting a deletion and a sync in one batch\n");
    blockstore_op_t del;
    bool del_done = false;
    del.opcode = BS_OP_DELETE;
    del.oid = oid;
    del.version = 3;
    del.buf = NULL;
    del.callback = [&](blockstore_op_t *op) { del_done = true; };
    blockstore_op_t sync;
    bool sync_done = false;
    sync.opcode = BS_OP_SYNC;
    sync.buf = NULL;
    sync.callback = [&](blockstore_op_t *op) { sync_done = true; };
    test.bs->enqueue_op(&del);
    test.bs->enqueue_op(&sync);
    while (!sync_done)
        test.ringloop->loop();
    assert(sync.retval == 0);
    // The deletion swallowed v2, so the sync could only report success after it
    assert(del_done);
    assert(del.retval == 0);

    printf("now the power goes away - the volatile cache is lost\n");
    test.destroy_bs();
    test.ringloop->reset();
    test.data_disk->discard_buffers(true, 0);
    test.init();

    printf("the object must be gone, not back at v1\n");
    blockstore_op_t rd;
    rd.opcode = BS_OP_READ;
    rd.oid = oid;
    rd.version = UINT64_MAX;
    rd.offset = 0;
    rd.len = 4096;
    rd.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, rd.len);
    test.exec_op(&rd);
    assert(rd.retval == -ENOENT);
    free(rd.buf);

    free(buf);
}

// The same scenario as test_zero_write_over_rollback_to_zero in the new store tests:
// a chain rolled back to version 0 is absent, and the next write (a zero-length EC
// "version marker") must behave like a write over a new object and read back as zeros.
static void test_zero_write_over_rollback_to_zero()
{
    printf("\n-- test_zero_write_over_rollback_to_zero\n");

    bs_test_t test;
    test.default_cfg();
    test.config["disable_data_fsync"] = "0";
    test.config["immediate_commit"] = "none";
    test.init();

    object_id oid = { .inode = 1, .stripe = 0 };
    uint32_t block_size = test.dsk().data_block_size;
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, block_size);

    blockstore_op_t op;
    op.oid = oid;
    op.buf = buf;

    printf("write v1 (unstable) and sync it\n");
    op.opcode = BS_OP_WRITE;
    op.version = 1;
    op.offset = 0;
    op.len = block_size;
    memset(buf, 0xAA, block_size);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);
    op.opcode = BS_OP_SYNC;
    test.exec_op(&op);
    assert(op.retval == 0);

    printf("roll back to v0\n");
    blockstore_op_t rb;
    rb.opcode = BS_OP_ROLLBACK;
    rb.len = 1;
    rb.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, sizeof(obj_ver_id));
    *((obj_ver_id*)rb.buf) = (obj_ver_id){ .oid = oid, .version = 0 };
    test.exec_op(&rb);
    assert(rb.retval == 0);
    free(rb.buf);

    printf("the object must be gone\n");
    blockstore_op_t rd;
    rd.opcode = BS_OP_READ;
    rd.oid = oid;
    rd.version = UINT64_MAX;
    rd.offset = 0;
    rd.len = block_size;
    rd.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, rd.len);
    test.exec_op(&rd);
    assert(rd.retval == -ENOENT);

    printf("zero-length marker write v2 over the rolled back chain\n");
    op.opcode = BS_OP_WRITE;
    op.version = 2;
    op.offset = 0;
    op.len = 0;
    test.exec_op(&op);
    assert(op.retval == 0);

    printf("stabilize v2\n");
    blockstore_op_t st;
    st.opcode = BS_OP_STABLE;
    st.len = 1;
    st.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, sizeof(obj_ver_id));
    *((obj_ver_id*)st.buf) = (obj_ver_id){ .oid = oid, .version = 2 };
    test.exec_op(&st);
    assert(st.retval == 0);
    free(st.buf);

    printf("v2 must be readable and contain zeros\n");
    rd.version = UINT64_MAX;
    memset(rd.buf, 0xCC, rd.len);
    test.exec_op(&rd);
    assert(rd.retval == (int)rd.len);
    assert(rd.version == 2);
    assert(memcheck(rd.buf, 0, rd.len));

    free(rd.buf);
    free(buf);
}

// A small write following an unsynced big write waits until that big write is synced, because
// the big write only gets its journal entry from the sync. A sync of an EARLIER big write of the
// same object must not let it go: its entry could then reach the disk without the entry of the
// big write it depends on, and the replay would put it on top of the older big write, giving a
// version that was never written. Found by test_blockstore_chaos --seed 133 --config 17
static void test_small_write_waits_for_its_own_big_write()
{
    printf("\n-- test_small_write_waits_for_its_own_big_write\n");

    bs_test_t test;
    test.default_cfg();
    test.config["disable_data_fsync"] = "0";
    test.config["immediate_commit"] = "none";
    test.init();
    printf("blockstore initialized\n");

    object_id oid = { .inode = 1, .stripe = 0 };
    const uint32_t bs_size = 128*1024;
    uint8_t *buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, bs_size);

    printf("write v1 (big)\n");
    blockstore_op_t op;
    op.opcode = BS_OP_WRITE;
    op.oid = oid;
    op.version = 1;
    op.offset = 0;
    op.len = bs_size;
    op.buf = buf;
    memset(buf, 0xAA, bs_size);
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    // Hold the data fsync of the first sync so that it stays in flight with only v1 taken over,
    // and swallow the data fsync of the sync submitted after it, so that v2 never gets journaled
    ring_data_t *held_fsync = NULL;
    bool sync1_done = false, swallowed = false;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (sqe->fd != MOCK_DATA_FD || sqe->opcode != IORING_OP_FSYNC)
            return false;
        if (!held_fsync)
        {
            bool ok = test.data_disk->submit(sqe);
            assert(ok);
            held_fsync = (ring_data_t*)sqe->user_data;
            return true;
        }
        if (sync1_done && !swallowed)
        {
            swallowed = true;
            return true;
        }
        return false;
    };
    printf("submitting the first sync and holding it in flight\n");
    blockstore_op_t sync1;
    sync1.opcode = BS_OP_SYNC;
    sync1.buf = NULL;
    sync1.callback = [&](blockstore_op_t *op) { sync1_done = true; };
    test.bs->enqueue_op(&sync1);
    for (int i = 0; i < 20 && !held_fsync; i++)
        test.ringloop->loop();
    assert(held_fsync);

    printf("write v2 (big) while the sync is in flight\n");
    memset(buf, 0xBB, bs_size);
    op.version = 2;
    test.exec_op(&op);
    assert(op.retval == (int)op.len);

    printf("write v3 (small) - it has to wait for v2 to be synced\n");
    uint8_t *buf3 = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 4096);
    memset(buf3, 0xCC, 4096);
    blockstore_op_t op3;
    bool op3_done = false;
    op3.opcode = BS_OP_WRITE;
    op3.oid = oid;
    op3.version = 3;
    op3.offset = 0;
    op3.len = 4096;
    op3.buf = buf3;
    op3.callback = [&](blockstore_op_t *op) { op3_done = true; };
    test.bs->enqueue_op(&op3);
    for (int i = 0; i < 20; i++)
        test.ringloop->loop();
    assert(!op3_done);

    printf("releasing the first sync - it syncs v1 only\n");
    test.ringloop->mark_completed(held_fsync);
    while (!sync1_done)
        test.ringloop->loop();
    assert(sync1.retval == 0);
    for (int i = 0; i < 20; i++)
        test.ringloop->loop();
    assert(swallowed);

    printf("stabilize v1, which writes the current journal sector out\n");
    blockstore_op_t st;
    st.opcode = BS_OP_STABLE;
    st.len = 1;
    st.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, sizeof(obj_ver_id));
    *((obj_ver_id*)st.buf) = (obj_ver_id){ .oid = oid, .version = 1 };
    test.exec_op(&st);
    assert(st.retval == 0);

    printf("restarting as if the process had died\n");
    test.sqe_handler = NULL;
    test.destroy_bs();
    test.ringloop->reset();
    test.init();

    printf("the object must come back as v1, v2 or v3 - not as v3 written over v1\n");
    blockstore_op_t rd;
    rd.opcode = BS_OP_READ;
    rd.oid = oid;
    rd.version = UINT64_MAX;
    rd.offset = 0;
    rd.len = bs_size;
    rd.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, rd.len);
    test.exec_op(&rd);
    assert(rd.retval == (int)rd.len);
    printf("got v%ju\n", rd.version);
    bool is_v1 = memcheck(rd.buf, 0xAA, bs_size);
    bool is_v2 = memcheck(rd.buf, 0xBB, bs_size);
    bool is_v3 = memcheck(rd.buf, 0xCC, 4096) && memcheck(rd.buf+4096, 0xBB, bs_size-4096);
    assert(is_v1 || is_v2 || is_v3);

    free(rd.buf);
    free(st.buf);
    free(buf3);
    free(buf);
}

// The same with immediate_commit=all: the ack of an EARLIER big write must not let go a small
// write which waits for a later big write that is still in flight
static void test_small_write_waits_for_its_own_big_write_imm()
{
    printf("\n-- test_small_write_waits_for_its_own_big_write_imm\n");

    bs_test_t test;
    test.default_cfg();
    test.init();
    printf("blockstore initialized\n");

    object_id oid = { .inode = 1, .stripe = 0 };
    const uint32_t bs_size = 128*1024;
    uint8_t *buf1 = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, bs_size);
    uint8_t *buf2 = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, bs_size);
    uint8_t *buf3 = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 4096);
    memset(buf1, 0xAA, bs_size);
    memset(buf2, 0xBB, bs_size);
    memset(buf3, 0xCC, 4096);

    // Let the data write of v1 through and swallow the data write of v2, so that v2 stays in flight
    int big_data_writes = 0;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (sqe->fd != MOCK_DATA_FD || sqe->opcode != IORING_OP_WRITEV || sqe->off < test.dsk().data_offset)
            return false;
        return (++big_data_writes) == 2;
    };

    printf("write v1 (big), v2 (big) and v3 (small) at once\n");
    blockstore_op_t op[3];
    bool done[3] = {};
    uint8_t *bufs[3] = { buf1, buf2, buf3 };
    for (int i = 0; i < 3; i++)
    {
        op[i].opcode = BS_OP_WRITE;
        op[i].oid = oid;
        op[i].version = i+1;
        op[i].offset = 0;
        op[i].len = i < 2 ? bs_size : 4096;
        op[i].buf = bufs[i];
        op[i].callback = [&done, i](blockstore_op_t *op) { done[i] = true; };
        test.bs->enqueue_op(&op[i]);
    }
    for (int i = 0; i < 50; i++)
        test.ringloop->loop();
    assert(big_data_writes == 2);
    assert(done[0] && op[0].retval == (int)bs_size);
    assert(!done[1]);
    printf("v1 is done, v2 is in flight - v3 has to wait for v2\n");
    assert(!done[2]);

    printf("restarting as if the process had died\n");
    test.sqe_handler = NULL;
    test.destroy_bs();
    test.ringloop->reset();
    test.init();

    printf("the object must come back as v1 - not as v3 written over v1\n");
    blockstore_op_t rd;
    rd.opcode = BS_OP_READ;
    rd.oid = oid;
    rd.version = UINT64_MAX;
    rd.offset = 0;
    rd.len = bs_size;
    rd.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, rd.len);
    test.exec_op(&rd);
    assert(rd.retval == (int)rd.len);
    printf("got v%ju\n", rd.version);
    assert(rd.version == 1 && memcheck(rd.buf, 0xAA, bs_size));

    free(rd.buf);
    free(buf3);
    free(buf2);
    free(buf1);
}

// Writes over a deletion wait until it is flushed, and then erase_dirty() puts every one of them
// after the first big write - big writes too - into WAIT_BIG. With immediate_commit=all only the
// ack of the previous big write lets them go, so it must release the next big write as well
static void test_writes_over_delete_released_imm()
{
    printf("\n-- test_writes_over_delete_released_imm\n");

    bs_test_t test;
    test.default_cfg();
    test.init();
    printf("blockstore initialized\n");

    object_id oid = { .inode = 1, .stripe = 0 };
    const uint32_t bs_size = 128*1024;
    uint8_t *buf1 = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, bs_size);
    uint8_t *buf2 = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, bs_size);
    uint8_t *buf3 = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, 4096);
    memset(buf1, 0xAA, bs_size);
    memset(buf2, 0xBB, bs_size);
    memset(buf3, 0xCC, 4096);

    printf("write v1 (big)\n");
    blockstore_op_t wr;
    wr.opcode = BS_OP_WRITE_STABLE;
    wr.oid = oid;
    wr.version = 1;
    wr.offset = 0;
    wr.len = bs_size;
    wr.buf = buf1;
    test.exec_op(&wr);
    assert(wr.retval == (int)wr.len);

    // All of them have to reach the queue before the event loop runs, so that the writes find
    // the deletion still unflushed and wait for it
    printf("delete v2, then write v1 (big), v2 (big) and v3 (small) over it at once\n");
    blockstore_op_t del;
    bool del_done = false;
    del.opcode = BS_OP_DELETE;
    del.oid = oid;
    del.version = 2;
    del.offset = 0;
    del.len = 0;
    del.buf = NULL;
    del.callback = [&](blockstore_op_t *op) { del_done = true; };
    test.bs->enqueue_op(&del);
    blockstore_op_t op[3];
    bool done[3] = {};
    uint8_t *bufs[3] = { buf1, buf2, buf3 };
    for (int i = 0; i < 3; i++)
    {
        op[i].opcode = BS_OP_WRITE_STABLE;
        op[i].oid = oid;
        op[i].version = i+1;
        op[i].offset = 0;
        op[i].len = i < 2 ? bs_size : 4096;
        op[i].buf = bufs[i];
        op[i].callback = [&done, i](blockstore_op_t *op) { done[i] = true; };
        test.bs->enqueue_op(&op[i]);
    }
    for (int i = 0; i < 200 && !(del_done && done[0] && done[1] && done[2]); i++)
        test.ringloop->loop();
    printf("done: del=%d v1=%d v2=%d v3=%d\n", del_done, done[0], done[1], done[2]);
    assert(del_done && del.retval == 0);
    for (int i = 0; i < 3; i++)
        assert(done[i] && op[i].retval == (int)op[i].len && op[i].version == (uint64_t)i+1);

    printf("the object must read as v3 written over v2\n");
    blockstore_op_t rd;
    rd.opcode = BS_OP_READ;
    rd.oid = oid;
    rd.version = UINT64_MAX;
    rd.offset = 0;
    rd.len = bs_size;
    rd.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, rd.len);
    test.exec_op(&rd);
    assert(rd.retval == (int)rd.len);
    assert(memcheck(rd.buf, 0xCC, 4096) && memcheck(rd.buf+4096, 0xBB, bs_size-4096));

    free(rd.buf);
    free(buf3);
    free(buf2);
    free(buf1);
}

// Tombstones are a heap-store (meta_format 3) feature, the v1 store must refuse them
static void test_tombstone_unsupported()
{
    printf("\n-- test_tombstone_unsupported\n");
    bs_test_t test;
    test.default_cfg();
    test.init();
    blockstore_op_t op;
    op.opcode = BS_OP_TOMBSTONE;
    op.oid = { .inode = INODE_WITH_POOL(1, 1), .stripe = 0 };
    op.version = 1;
    op.offset = 0;
    op.len = 0;
    op.buf = NULL;
    test.exec_op(&op);
    assert(op.retval == -EOPNOTSUPP);
}

// Checksums of the buffer that the failed read didn't fill must not be verified
static void test_read_error_is_eio(const char *csum_block_size, int disk_res)
{
    printf("\n-- test_read_error_is_eio csum_block_size=%s disk_res=%d\n", csum_block_size, disk_res);

    bs_test_t test;
    test.default_cfg();
    test.config["data_csum_type"] = csum_block_size[0] ? "crc32c" : "none";
    test.config["csum_block_size"] = csum_block_size;
    test.init();

    blockstore_op_t op;
    op.opcode = BS_OP_WRITE_STABLE;
    op.oid = { .inode = 1, .stripe = 0 };
    op.version = 1;
    op.offset = 0;
    op.len = 16*1024;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, op.len);
    memset(op.buf, 0xAA, op.len);
    test.exec_op(&op);
    assert(op.retval == op.len);

    // Fail every read from the data area
    int failed_reads = 0;
    test.sqe_handler = [&](io_uring_sqe *sqe)
    {
        if (sqe->fd != MOCK_DATA_FD || sqe->opcode != IORING_OP_READV || sqe->off < test.dsk().data_offset)
            return false;
        ((ring_data_t*)sqe->user_data)->res = disk_res;
        test.ringloop->mark_completed((ring_data_t*)sqe->user_data);
        failed_reads++;
        return true;
    };
    blockstore_op_t read_op;
    read_op.opcode = BS_OP_READ;
    read_op.oid = { .inode = 1, .stripe = 0 };
    read_op.version = UINT64_MAX;
    read_op.offset = 0;
    read_op.len = 16*1024;
    read_op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, read_op.len);
    memset(read_op.buf, 0xCC, read_op.len);
    test.exec_op(&read_op);
    test.sqe_handler = NULL;
    assert(failed_reads > 0);
    assert(read_op.retval == -EIO);

    free(op.buf);
    free(read_op.buf);
}

static void test_limited_list_returns_all_objects(int count, int step, int deleted, bool journaled)
{
    printf("\n-- test_limited_list_returns_all_objects count=%d step=%d deleted=%d journaled=%d\n", count, step, deleted, journaled);

    bs_test_t test;
    test.default_cfg();
    test.init();

    uint32_t block_size = test.dsk().data_block_size;
    blockstore_op_t op;
    op.offset = 0;
    op.buf = (uint8_t*)memalign_or_die(MEM_ALIGNMENT, block_size);
    memset(op.buf, 0xAA, block_size);
    std::map<uint64_t, uint64_t> expected, listed;
    auto run = [&](int opcode, int num, uint64_t version)
    {
        op.opcode = opcode;
        op.oid = { .inode = 1, .stripe = (uint64_t)num*block_size };
        op.version = version;
        op.len = opcode == BS_OP_DELETE ? 0 : block_size;
        test.exec_op(&op);
        assert(op.retval == (int)op.len);
        if (opcode == BS_OP_DELETE)
            expected.erase(op.oid.stripe);
        else
            expected[op.oid.stripe] = version;
    };
    for (int i = 0; i < count; i++)
        run(BS_OP_WRITE_STABLE, i*step, 1);
    test.force_compaction();
    for (int i = 0; i < deleted; i++)
        run(BS_OP_DELETE, i*step, 2);
    if (journaled)
    {
        run(BS_OP_WRITE_STABLE, 0, 2);
        run(BS_OP_WRITE_STABLE, 0, 3);
        run(BS_OP_WRITE_STABLE, 1, 1);
        assert(test.find_dirty_entry(op.oid, 1));
    }

    const uint32_t limit = 4;
    uint64_t start = 0;
    for (int page = 0; page < count; page++)
    {
        blockstore_op_t ls = {};
        ls.opcode = BS_OP_LIST;
        ls.min_oid = { .inode = 1, .stripe = start };
        ls.max_oid = { .inode = 1, .stripe = UINT64_MAX };
        ls.list_stable_limit = limit;
        test.exec_op(&ls);
        assert(ls.retval >= 0);
        auto *list = (obj_ver_id*)ls.buf;
        for (int i = 0; i < ls.retval; i++)
        {
            assert(!listed.count(list[i].oid.stripe));
            listed[list[i].oid.stripe] = list[i].version;
        }
        if (ls.version >= limit)
            start = list[ls.version-1].oid.stripe+1;
        free(ls.buf);
        if (ls.version < limit)
            break;
    }
    printf("listed %zu objects of %zu\n", listed.size(), expected.size());
    assert(listed == expected);

    free(op.buf);
}

int main(int narg, char *args[])
{
    test_preserve_corruption();
    test_validate_padded_journal();
    test_flush_partial_csum_block_over_hole();
    test_read_padded_big_write_at_offset();
    test_read_sparse_clean_bitmap_multi_zero_runs();
    test_read_padded_big_write_outside_read();
    test_read_retry_on_ring_full_1M_csum4k_clean();
    test_read_free_clean_loc_used();
    test_read_after_flush_verifies_csum("16384", false);
    test_read_after_flush_verifies_csum("16384", true);
    test_read_after_flush_verifies_csum("4096", false);
    test_read_after_flush_verifies_csum("4096", true);
    test_read_error_is_eio("16384", -EIO);
    test_read_error_is_eio("4096", -EIO);
    test_read_error_is_eio("4096", -ENODATA);
    test_read_error_is_eio("", -ENODATA);
    test_read_error_is_eio("", 4096);
    test_read_error_is_eio("", 0);
    test_meta_tail_reload();
    test_write_no_space_eagain();
    test_selective_sync_eagain();
    test_read_bitmap_of_deleted_object();
    test_used_blocks_replay_stable_over_small_write();
    test_used_blocks_replay_delete_over_unstable_big_write();
    test_delete_over_ec_write();
    test_delete_over_ec_write_unstable();
    test_journal_write_order();
    test_first_write_keeps_journal_superblock();
    test_read_journal_small_write_without_csums();
    test_padded_journal_read_pins_sector();
    test_delete_while_sync_in_flight();
    test_delete_after_append_to_flying_journal_sector();
    test_rollback_over_unsynced_write();
    test_replay_reused_block_of_deleted_object();
    test_write_over_delete_with_concurrent_sync();
    test_delete_over_big_write_in_flying_sync();
    test_second_sync_waits_for_the_first();
    test_ack_waits_for_earlier_journal_data();
    test_no_double_submit_of_journal_sector();
    test_recovered_state_is_made_durable();
    test_rollback_over_stable_write();
    test_rollback_over_stable_delete();
    test_sync_waits_for_delete_taking_over_unsynced();
    test_zero_write_over_rollback_to_zero();
    test_small_write_waits_for_its_own_big_write();
    test_small_write_waits_for_its_own_big_write_imm();
    test_writes_over_delete_released_imm();
    test_tombstone_unsupported();
    test_limited_list_returns_all_objects(10, 1, 0, false);
    test_limited_list_returns_all_objects(10, 1, 1, false);
    test_limited_list_returns_all_objects(20, 1, 12, false);
    test_limited_list_returns_all_objects(10, 2, 0, true);
    return 0;
}
