// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#pragma once

#ifndef _LARGEFILE64_SOURCE
#define _LARGEFILE64_SOURCE
#endif

#include <stdint.h>

#include <string>
#include <map>
#include <functional>

#include "object_id.h"
#include "ringloop.h"
#include "timerfd_manager.h"

// Default block size is 128 KB, current allowed range is 4K - 128M
#define DEFAULT_DATA_BLOCK_ORDER 17
#define MIN_DATA_BLOCK_SIZE 4*1024
#define MAX_DATA_BLOCK_SIZE 128*1024*1024
#define DEFAULT_BITMAP_GRANULARITY 4096

#define MIN_JOURNAL_SIZE 1024*1024

#define BS_OP_MIN 1
#define BS_OP_READ 1
#define BS_OP_WRITE 2
#define BS_OP_WRITE_STABLE 3
#define BS_OP_SYNC 4
#define BS_OP_STABLE 5
#define BS_OP_DELETE 6
#define BS_OP_LIST 7
#define BS_OP_ROLLBACK 8
#define BS_OP_TOMBSTONE 9
#define BS_OP_MAX 9

#define BS_OP_PRIVATE_DATA_SIZE 256

#define IMMEDIATE_NONE 0
#define IMMEDIATE_SMALL 1
#define IMMEDIATE_ALL 2

/*

All operations may be submitted in any order, because reads only see completed writes,
syncs only sync completed writes and writes don't depend on each other.

The only restriction is that the external code MUST NOT submit multiple writes for one
object in parallel. This is a natural restriction because `version` numbers are used though.

Blockstore opcode documentation:

## BS_OP_READ / BS_OP_WRITE / BS_OP_WRITE_STABLE

Read or write object data. WRITE_STABLE writes a version that doesn't require marking as stable.

Input:
- oid = requested object
- version = requested version.
  For reads:
  - version == 0: read the last stable version,
  - version == UINT64_MAX: read the last version,
  - otherwise: read the newest version that is <= the specified version
  - reads aren't guaranteed to return data from previous unfinished writes
  For writes:
  - if version == 0, a new version is assigned automatically
  - if version != 0, it is assigned for the new write if possible, otherwise -EINVAL is returned
- offset, len = offset and length within object. length may be zero, in that case
  read operation only returns the version / write operation only bumps the version
- buf = pre-allocated buffer for data (read) / with data (write). may be NULL if len == 0.
- bitmap = pointer to the new 'external' object bitmap data. Its part which is respective to the
  write request is copied into the metadata area bitwise and stored there.

Output:
- retval = number of bytes actually read/written or negative error number
  -EINVAL = invalid input parameters
  -ENOENT = requested object/version does not exist for reads
  -ENODATA = requested object/version is a tombstone
  -EEXIST = requested version to write already exists
  -ENOSPC = no space left in the store for writes
  -EAGAIN = temporary failure, operation should be retried (notably, writes may be retried
    after stabilizing some journaled entries and freeing up journal space)
  -EDOM = checksum error
- version = the version actually read or written

## BS_OP_DELETE

Delete an object.

Input:
- oid = requested object
- version = requested version. Treated the same as with BS_OP_WRITE, except that a delete
  is guarded: if the object's current head version is greater than `version`, the object
  was recreated above this delete and it's skipped (retval = 0). version = 0 means an
  unconditional delete

Output:
- retval = 0 or negative error number (-EINVAL, -EAGAIN)
- version = the version actually written (delete is initially written as an object version)

## BS_OP_TOMBSTONE

Write a versioned deletion marker (tombstone): an object version that records the object
as DELETED as of `version`. Unlike BS_OP_DELETE, which is physically removed from the
index once all older versions are garbage, a tombstone persists and is reported by
BS_OP_LIST in a dedicated tombstone section, so that "deleted" can be told apart from
"lost" after peering. Like a delete, a tombstone is stable immediately, it erases all
older versions of the object (they become garbage), and reads over it return -ENODATA.
A versioned tombstone is never removed by compaction; it is only erased by a newer
write or a newer tombstone over the same object.

Input:
- oid = requested object
- version = tombstone version. 0 = assign head_version + 1 automatically.
  A tombstone may only be written over a version strictly lower than itself; writing
  over an absent object (already deleted) is a no-op success, writing version <= the
  version already present returns -EEXIST for data heads.

Output:
- retval = 0, -EEXIST or negative error number (-EINVAL, -EAGAIN, -ENOSPC)
- version = the tombstone version actually written

## BS_OP_SYNC

Make sure all previously issued modifications reach physical media.

Input: Nothing except opcode
Output:
- retval = 0 or negative error number (-EINVAL, -EAGAIN)

## BS_OP_STABLE / BS_OP_ROLLBACK

Mark objects as stable / rollback previous unstable writes.

Input:
- len = count of obj_ver_id's to stabilize or rollback
  - stabilize: all object versions up to the requested version of each object are marked as stable
  - rollback: all objects are rolled back to the requested stable versions
- buf = pre-allocated obj_ver_id array <len> units long

Output:
- retval = 0 or negative error number (-ENOENT if no such version for stabilize)

## BS_OP_LIST

Get a list of all objects in this Blockstore.

Input:
- pg_alignment = PG alignment
- pg_count = PG count or 0 to list all objects
- pg_number = PG number
- list_stable_limit = max number of clean objects in the reply
  it's guaranteed that dirty objects are returned from the same interval,
  i.e. from (min_oid .. min(max_oid, max(returned stable OIDs)))
- min_oid = min inode/stripe or 0 to list all objects
- max_oid = max inode/stripe or 0 to list all objects

Output:
- retval = total obj_ver_id count or negative error number
  -ENOMEM = could not allocate memory for the listing
  -EAGAIN = pool sharding settings are incorrect, please reshard and retry
- version = stable obj_ver_id count
- buf = obj_ver_id array allocated by the blockstore. Stable versions come first.
  You must free it yourself after usage with free().
- tombstone_count = number of trailing obj_ver_id entries which are versioned tombstones
  (deleted markers). The reply layout is [stable][unstable][tombstones]: entries in
  buf[retval-tombstone_count .. retval) are tombstones. When list_stable_limit is set,
  the page ends at its last stable oid: unstable and tombstone entries beyond it are
  cut, so a limited listing may omit tombstones. Consumers that must see every
  tombstone (peering) have to list without a limit.
  Output includes all objects for which (((inode + stripe / <PG alignment>) % <PG count>) == <PG number>).

*/

struct __attribute__ ((visibility("default"))) blockstore_op_t
{
    // operation
    uint64_t opcode = 0;
    // finish callback
    std::function<void (blockstore_op_t*)> callback;
    union __attribute__((__packed__))
    {
        // R/W
        struct __attribute__((__packed__))
        {
            object_id oid;
            uint64_t version;
            uint32_t offset;
            uint32_t len;
        };
        // List
        struct __attribute__((__packed__))
        {
            object_id min_oid;
            object_id max_oid;
            uint32_t pg_alignment;
            uint32_t pg_count;
            uint32_t pg_number;
            uint32_t list_stable_limit;
        };
    };
    // BS_OP_LIST output: count of trailing tombstone entries (see BS_OP_LIST docs)
    uint64_t tombstone_count = 0;
    uint8_t *buf = NULL;
    uint8_t *bitmap = NULL;
    int64_t retval = 0;

    uint8_t private_data[BS_OP_PRIVATE_DATA_SIZE];
};

typedef std::map<std::string, std::string> blockstore_config_t;

class __attribute__((visibility("default"))) blockstore_i
{
public:
    static blockstore_i* create(blockstore_config_t & config, ring_loop_i *ringloop, timerfd_manager_t *tfd);

    virtual ~blockstore_i() = default;

    // Update configuration
    virtual void parse_config(blockstore_config_t & config) = 0;

    // Reshard database for a pool in chunks
    // MUST be called only when nobody makes any modifications to the DB for this pool
    virtual void* reshard_start(pool_id_t pool, uint32_t pg_count, uint32_t pg_stripe_size, uint64_t chunk_limit) = 0;
    virtual bool reshard_continue(void *reshard_state, uint64_t chunk_limit) = 0;

    // Event loop
    virtual void loop() = 0;

    // Returns true when blockstore is ready to process operations
    // (Although you're free to enqueue them before that)
    virtual bool is_started() = 0;

    // Returns true when blockstore is stalled
    virtual bool is_stalled() = 0;

    // Returns true when it's safe to destroy the instance. If destroying the instance
    // requires to purge some queues, starts that process. Should be called in the event
    // loop until it returns true.
    virtual bool is_safe_to_stop() = 0;

    // Submission
    virtual void enqueue_op(blockstore_op_t *op) = 0;

    // Simplified synchronous operation: get object bitmap & current version
    virtual int read_bitmap(object_id oid, uint64_t target_version, void *bitmap, uint64_t *result_version = NULL) = 0;

    // Get per-inode space usage statistics
    virtual const std::map<uint64_t, uint64_t> & get_inode_space_stats() = 0;

    // Set per-pool no_inode_stats
    virtual void set_no_inode_stats(const std::vector<uint64_t> & pool_ids) = 0;

    // Print diagnostics to stdout
    virtual void dump_diagnostics() = 0;

    // Get diagnostic string for an operation
    virtual std::string get_op_diag(blockstore_op_t *op) = 0;

    virtual uint32_t get_block_size() = 0;
    virtual uint64_t get_block_count() = 0;
    virtual uint64_t get_free_block_count() = 0;

    virtual uint64_t get_journal_size() = 0;

    virtual uint32_t get_bitmap_granularity() = 0;

    virtual uint64_t get_live_entries() = 0;
    virtual uint64_t get_live_memory() = 0;
    virtual uint64_t get_garbage_entries() = 0;
    virtual uint64_t get_garbage_memory() = 0;

    // Whether this store persists tombstones (BS_OP_TOMBSTONE), enabling two-phase deletes
    virtual bool supports_tombstones() { return false; }
};
