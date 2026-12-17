// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)
//
// Validation of RPC-over-RDMA read chunk lists

#pragma once

#include "proto/rpc_rdma.h"

#include <stdint.h>
#include <stddef.h>

struct rdma_read_chunks_info_t
{
    size_t count = 0;
    size_t total_size = 0;
};

enum rdma_read_chunks_error_t
{
    RDMA_READ_CHUNKS_OK = 0,
    RDMA_READ_CHUNKS_TOO_MANY = -1,
    RDMA_READ_CHUNKS_BAD_LENGTH = -2,
    RDMA_READ_CHUNKS_SIZE_OVERFLOW = -3,
    RDMA_READ_CHUNKS_TOO_LARGE = -4,
    RDMA_READ_CHUNKS_BAD_POSITION = -5,
};

// Validate a read chunk list before allocating an MR / posting RDMA reads.
// - count is bounded by max_count
// - each chunk length is non-zero and bounded by max_chunk_size
// - the total length is checked for overflow and bounded by max_total_size
// - remote offset+length does not overflow
// - chunks are contiguous in the XDR stream (no gaps or overlaps)
inline int parse_rdma_read_chunks(const xdr_read_list *reads, size_t max_count,
    size_t max_chunk_size, size_t max_total_size, rdma_read_chunks_info_t *info)
{
    if (!info)
        return RDMA_READ_CHUNKS_BAD_LENGTH;
    *info = rdma_read_chunks_info_t();
    if (!reads)
        return RDMA_READ_CHUNKS_OK;
    uint64_t expected_pos = 0;
    bool has_prev = false;
    for (const xdr_read_list *cur = reads; cur; cur = cur->next)
    {
        if (info->count >= max_count)
            return RDMA_READ_CHUNKS_TOO_MANY;
        uint32_t len = cur->entry.target.length;
        if (!len || len > max_chunk_size)
            return RDMA_READ_CHUNKS_BAD_LENGTH;
        if (cur->entry.target.offset + len < cur->entry.target.offset)
            return RDMA_READ_CHUNKS_BAD_POSITION;
        if (has_prev)
        {
            if ((uint64_t)cur->entry.position != expected_pos)
                return RDMA_READ_CHUNKS_BAD_POSITION;
        }
        else
        {
            expected_pos = cur->entry.position;
            has_prev = true;
        }
        expected_pos += len;
        if (expected_pos > UINT32_MAX)
            return RDMA_READ_CHUNKS_BAD_POSITION;
        if (info->total_size > SIZE_MAX - len)
            return RDMA_READ_CHUNKS_SIZE_OVERFLOW;
        info->total_size += len;
        if (info->total_size > max_total_size)
            return RDMA_READ_CHUNKS_TOO_LARGE;
        info->count++;
    }
    return RDMA_READ_CHUNKS_OK;
}
