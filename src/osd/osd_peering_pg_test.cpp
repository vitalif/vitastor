// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#ifndef _LARGEFILE64_SOURCE
#define _LARGEFILE64_SOURCE
#endif

#include <assert.h>
#include <set>
#include "malloc_or_die.h"
#include "osd_peering_pg.cpp"
#define STRIPE_SHIFT 12

/**
 * TODO tests for object & pg state calculation.
 *
 * 1) pg=1,2,3. objects:
 *    v1=1s,2s,3s -> clean
 *    v1=1s,2s,3 v2=1s,2s,_ -> degraded + needs_rollback
 *    v1=1s,2s,_ -> degraded
 *    v1=1s,2s,3s v2=1,6,_ -> degraded + needs_stabilize
 *    v1=2s,1s,3s -> misplaced
 *    v1=4,5,6 -> misplaced + needs_stabilize
 *    v1=1s,2s,6s -> misplaced
 * 2) ...
 */

static uint64_t test_rand_state;

static uint64_t test_rand()
{
    test_rand_state ^= test_rand_state << 13;
    test_rand_state ^= test_rand_state >> 7;
    test_rand_state ^= test_rand_state << 17;
    return test_rand_state;
}

// Merged object lists must come out in the same order as after sorting them as a whole,
// whatever the order inside each list: sorted, two sorted parts (store v1 stable list),
// sorted by version ascending (store v1 unstable list), or unordered (the new store)
static void test_merge_order(uint64_t seed)
{
    test_rand_state = seed;
    obj_ver_merge_t merge;
    std::vector<obj_ver_role> expected;
    std::vector<obj_ver_id*> bufs;
    osd_num_t osd_count = 1 + test_rand() % 8;
    for (osd_num_t osd_num = 1; osd_num <= osd_count; osd_num++)
    {
        std::vector<obj_ver_id> segs[3];
        for (int seg = 0; seg < 3; seg++)
        {
            std::set<obj_ver_id> uniq;
            uint64_t n = test_rand() % 3 ? test_rand() % 2000 : test_rand() % 20;
            for (uint64_t i = 0; i < n; i++)
            {
                uniq.insert((obj_ver_id){
                    .oid = { .inode = 1 + test_rand() % 3, .stripe = ((test_rand() % 300) << STRIPE_SHIFT) | (test_rand() % 4) },
                    // Segments of one LIST don't share versions
                    .version = 1 + seg*10 + test_rand() % 4,
                });
            }
            auto & list = segs[seg];
            list.assign(uniq.begin(), uniq.end());
            int shape = test_rand() % 4;
            if (shape == 0 || shape == 1)
            {
                std::sort(list.begin(), list.end(), [](const obj_ver_id & a, const obj_ver_id & b)
                {
                    return (obj_ver_role){ .oid = a.oid, .version = a.version } < (obj_ver_role){ .oid = b.oid, .version = b.version };
                });
            }
            if (shape == 1)
            {
                std::stable_partition(list.begin(), list.end(), [](const obj_ver_id & ov) { return (ov.oid.stripe >> STRIPE_SHIFT) % 7 != 0; });
            }
            else if (shape == 3)
            {
                for (size_t i = list.size(); i > 1; i--)
                    std::swap(list[i-1], list[test_rand() % i]);
            }
            for (auto & ov: list)
            {
                expected.push_back({ .oid = ov.oid, .version = ov.version, .osd_num = osd_num, .is_stable = seg != 1, .is_tomb = seg == 2 });
            }
        }
        // One buffer per OSD, [stable][unstable][tombstones], as LIST returns it
        size_t n0 = segs[0].size(), n1 = segs[1].size(), n2 = segs[2].size();
        obj_ver_id *buf = (obj_ver_id*)malloc_or_die(sizeof(obj_ver_id) * (n0+n1+n2 ? n0+n1+n2 : 1));
        bufs.push_back(buf);
        std::copy(segs[0].begin(), segs[0].end(), buf);
        std::copy(segs[1].begin(), segs[1].end(), buf+n0);
        std::copy(segs[2].begin(), segs[2].end(), buf+n0+n1);
        merge.add(osd_num, buf, n0, true, false);
        merge.add(osd_num, buf+n0, n1, false, false);
        merge.add(osd_num, buf+n0+n1, n2, true, true);
    }
    std::sort(expected.begin(), expected.end());
    merge.start();
    obj_ver_role ov;
    size_t i = 0;
    while (merge.next(ov))
    {
        assert(i < expected.size());
        assert(ov.oid == expected[i].oid && ov.version == expected[i].version && ov.osd_num == expected[i].osd_num &&
            ov.is_stable == expected[i].is_stable && ov.is_tomb == expected[i].is_tomb);
        i++;
    }
    assert(i == expected.size());
    for (auto buf: bufs)
        free(buf);
}

static void test_large_xor()
{
    pg_t pg = {
        .state = PG_PEERING,
        .scheme = POOL_SCHEME_XOR,
        .pg_cursize = 3,
        .pg_size = 3,
        .pg_minsize = 2,
        .pg_data_size = 2,
        .pg_num = 1,
        .target_set = { 1, 2, 3 },
        .cur_set = { 1, 2, 3 },
        .peering_state = new pg_peering_state_t(),
    };
    for (osd_num_t osd_num = 1; osd_num <= 3; osd_num++)
    {
        pg_list_result_t r = {
            .buf = (obj_ver_id*)malloc_or_die(sizeof(obj_ver_id) * 1024*1024*8),
            .total_count = 1024*1024*8,
            .stable_count = (uint64_t)(1024*1024*8 - (osd_num == 1 ? 10 : 0)),
        };
        for (uint64_t i = 0; i < r.total_count; i++)
        {
            r.buf[i] = {
                .oid = {
                    .inode = 1,
                    .stripe = (i << STRIPE_SHIFT) | (osd_num-1),
                },
                .version = (uint64_t)(osd_num == 1 && i >= r.total_count - 10 ? 2 : 1),
            };
        }
        pg.peering_state->list_results[osd_num] = r;
    }
    pg.calc_object_states(0);
    printf("deviation variants=%jd clean=%ju\n", pg.state_dict.size(), pg.clean_count);
    for (auto it: pg.state_dict)
    {
        printf("dev: state=%jx\n", it.second.state);
    }
    assert(pg.clean_count == 1024*1024*8-10);
    assert(pg.state_dict.size() == 1 && pg.state_dict.begin()->second.state == OBJ_DEGRADED);
    assert(pg.degraded_objects.size() == 10);
    // The unstable v2 on one OSD of 3 is rolled back; that OSD has no v1 of its part
    assert(pg.ver_override.size() == 10 && pg.flush_actions.size() == 10);
    for (auto & fa: pg.flush_actions)
    {
        assert(fa.first.osd_num == 1 && fa.second.rollback && fa.second.rollback_to == 0);
    }
}

// Counts reported by a peer beyond its list must not make the merge read past the buffer
static void test_bad_counts()
{
    pg_t pg = {
        .state = PG_PEERING,
        .scheme = POOL_SCHEME_XOR,
        .pg_cursize = 3,
        .pg_size = 3,
        .pg_minsize = 2,
        .pg_data_size = 2,
        .pg_num = 1,
        .target_set = { 1, 2, 3 },
        .cur_set = { 1, 2, 3 },
        .peering_state = new pg_peering_state_t(),
    };
    for (osd_num_t osd_num = 1; osd_num <= 3; osd_num++)
    {
        pg_list_result_t r = {
            .buf = (obj_ver_id*)malloc_or_die(sizeof(obj_ver_id)),
            .total_count = 1,
            .stable_count = (uint64_t)(osd_num == 1 ? 5 : 1),
            .tombstone_count = (uint64_t)(osd_num == 1 ? 5 : 0),
        };
        r.buf[0] = { .oid = { .inode = 1, .stripe = osd_num-1 }, .version = 1 };
        pg.peering_state->list_results[osd_num] = r;
    }
    pg.calc_object_states(0);
    assert(pg.clean_count == 1 && pg.state_dict.size() == 0);
}

int main(int argc, char *argv[])
{
    for (uint64_t seed = 1; seed <= 200; seed++)
    {
        test_merge_order(seed);
    }
    printf("merge order: ok\n");
    test_large_xor();
    test_bad_counts();
    return 0;
}
