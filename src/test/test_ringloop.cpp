// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

// ring_loop_t::restore() must handle 32-bit sqe_tail wrap and SQE128 indexing
// Run: test_ringloop (skips if io_uring is unavailable)

#undef NDEBUG
#include <assert.h>
#include <stdio.h>
#include <errno.h>
#include <stdexcept>
#include <string>
#include <functional>
#include <vector>
#include <map>
#include <mutex>

#define class struct
#include "ringloop.h"
#undef class

#define SKIP_RETURN_CODE 77

int main()
{
    try
    {
        // SQE128: each allocated slot is indexed at (tail & mask) << 1
        {
            ring_loop_t loop(16, false, true);
            unsigned saved = loop.save();
            assert(loop.get_sqe());
            assert(loop.get_sqe());
            loop.restore(saved);
            assert(loop.free_ring_data.size() == 16);
            assert(loop.space_left() == 15);
        }
        // 32-bit sqe_tail wrap between save() and restore()
        {
            ring_loop_t loop(16, false, false);
            loop.ring.sq.sqe_tail = 0xFFFFFFFFu;
            *loop.ring.sq.khead = 0xFFFFFFF0u;
            unsigned saved = loop.save();
            assert(saved == 0xFFFFFFFFu);
            assert(loop.get_sqe());
            assert(loop.ring.sq.sqe_tail == 0u);
            loop.restore(saved);
            assert(loop.ring.sq.sqe_tail == saved);
            assert(loop.free_ring_data.size() == 16);
        }
        // And with SQE128 at the wrap point
        {
            ring_loop_t loop(16, false, true);
            loop.ring.sq.sqe_tail = 0xFFFFFFFFu;
            *loop.ring.sq.khead = 0xFFFFFFF0u;
            unsigned saved = loop.save();
            assert(loop.get_sqe());
            assert(loop.ring.sq.sqe_tail == 0u);
            loop.restore(saved);
            assert(loop.ring.sq.sqe_tail == saved);
            assert(loop.free_ring_data.size() == 16);
        }
    }
    catch (std::runtime_error & e)
    {
        printf("test_ringloop: io_uring is not available (%s), skipped\n", e.what());
        return SKIP_RETURN_CODE;
    }
    printf("test_ringloop: OK\n");
    return 0;
}
