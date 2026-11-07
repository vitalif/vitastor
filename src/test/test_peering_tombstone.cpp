// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)
//
// Unit tests for tombstone adoption in pg_t::calc_object_states.
// Replicated pool, pg_size=3, cur_set={1,2,3}. LIST layout per OSD is
// [stable][unstable][tombstones] as reported by blockstore BS_OP_LIST.

#ifndef _LARGEFILE64_SOURCE
#define _LARGEFILE64_SOURCE
#endif

#include <stdio.h>
#include <assert.h>
#include <vector>
#include "malloc_or_die.h"
#include "osd_peering_pg.h"

#define INODE INODE_WITH_POOL(1, 1)

struct list_builder
{
    std::vector<obj_ver_id> stable, unstable, tomb;

    list_builder& st(uint64_t v)
    {
        stable.push_back((obj_ver_id){ .oid = { INODE, 0 }, .version = v });
        return *this;
    }
    list_builder& un(uint64_t v)
    {
        unstable.push_back((obj_ver_id){ .oid = { INODE, 0 }, .version = v });
        return *this;
    }
    list_builder& tb(uint64_t v)
    {
        tomb.push_back((obj_ver_id){ .oid = { INODE, 0 }, .version = v });
        return *this;
    }
    pg_list_result_t result()
    {
        size_t n = stable.size() + unstable.size() + tomb.size();
        pg_list_result_t r = {
            .buf = (obj_ver_id*)malloc_or_die(sizeof(obj_ver_id) * (n ? n : 1)),
            .total_count = n,
            .stable_count = stable.size(),
            .tombstone_count = tomb.size(),
        };
        size_t pos = 0;
        for (auto & e: stable) r.buf[pos++] = e;
        for (auto & e: unstable) r.buf[pos++] = e;
        for (auto & e: tomb) r.buf[pos++] = e;
        return r;
    }
};

static pg_t make_pg(pg_peering_state_t *ps)
{
    pg_t pg = {
        .scheme = POOL_SCHEME_REPLICATED,
        .pg_cursize = 3,
        .pg_size = 3,
        .pg_minsize = 2,
        .pg_data_size = 3,
        .pool_id = 1,
        .pg_num = 1,
        .target_set = { 1, 2, 3 },
        .cur_set = { 1, 2, 3 },
    };
    pg.peering_state = ps;
    return pg;
}

// S1: tombstone at v2 on all 3 OSDs - the recorded deletion is agreed everywhere,
// but phase 2 is still pending: the object is a tomb (cleanup work), not "clean"
static void test_clean_tombstone()
{
    printf("-- clean_tombstone\n");
    pg_peering_state_t *ps = new pg_peering_state_t();
    for (osd_num_t osd = 1; osd <= 3; osd++)
        ps->list_results[osd] = list_builder().tb(2).result();
    pg_t pg = make_pg(ps);
    pg.calc_object_states(0);
    assert(pg.state & PG_ACTIVE);
    assert(!(pg.state & PG_HAS_DEGRADED));
    assert(!(pg.state & PG_HAS_UNCLEAN));
    assert(pg.state & PG_HAS_TOMB);
    assert(pg.total_count == 1);
    // An agreed tombstone is pending work, not a clean object
    assert(pg.clean_count == 0);
    assert(pg.tomb_objects.size() == 1);
    // The adopted version isn't stored anywhere: the cleanup machine and read
    // answers query the tombstone record from the store
    auto & st = pg.state_dict.begin()->second;
    assert(st.state & OBJ_TOMB);
    assert(!(st.state & (OBJ_DEGRADED | OBJ_INCOMPLETE | OBJ_INCONSISTENT)));
    assert(pg.flush_actions.size() == 0);
    assert(pg.ver_override.size() == 0);
}

// S2: tombstone at v2 on OSDs 1,2; old stable data v1 on OSD 3 = incomplete
// deletion: target is the tombstone, object is degraded, OSD 3 copy is outdated
static void test_incomplete_delete()
{
    printf("-- incomplete_delete\n");
    pg_peering_state_t *ps = new pg_peering_state_t();
    ps->list_results[1] = list_builder().tb(2).result();
    ps->list_results[2] = list_builder().tb(2).result();
    ps->list_results[3] = list_builder().st(1).result();
    pg_t pg = make_pg(ps);
    pg.calc_object_states(0);
    assert(pg.state & PG_ACTIVE);
    assert(pg.state & PG_HAS_MISPLACED);
    assert(pg.state_dict.size() == 1);
    auto & st = pg.state_dict.begin()->second;
    assert(st.state & OBJ_MISPLACED);
    assert(st.object_count == 1);
    // OSDs 1 and 2 hold the target (tombstone), OSD 3 holds an outdated copy
    assert(st.osd_set.size() == 3);
    // Target tombstone locs are stamped with LOC_TOMB so that phase-2 cleanup
    // and placement can tell them apart from data locs
    assert(st.osd_set[0].osd_num == 1 && st.osd_set[0].loc_bad == LOC_TOMB);
    assert(st.osd_set[1].osd_num == 2 && st.osd_set[1].loc_bad == LOC_TOMB);
    assert(st.osd_set[2].osd_num == 3 && st.osd_set[2].loc_bad == LOC_OUTDATED);
    // Nothing unstable - no flush actions, data below the tombstone is swept in phase 2
    assert(pg.flush_actions.size() == 0);
    assert(pg.ver_override.size() == 0);
    assert(pg.misplaced_objects.size() == 0);
    assert(pg.degraded_objects.size() == 0);
    assert(pg.tomb_objects.size() == 1);
}

// S3: stable data v2 on OSD 1 conflicts with tombstone v2 - delete wins:
// the data copy is outdated and misplaced, target copies are just the tombstones
static void test_delete_wins_at_same_version()
{
    printf("-- delete_wins_at_same_version\n");
    pg_peering_state_t *ps = new pg_peering_state_t();
    ps->list_results[1] = list_builder().st(2).result();
    ps->list_results[2] = list_builder().tb(2).result();
    ps->list_results[3] = list_builder().tb(2).result();
    pg_t pg = make_pg(ps);
    pg.calc_object_states(0);
    assert(pg.state & PG_ACTIVE);
    assert(pg.state & PG_HAS_MISPLACED);
    assert(pg.state_dict.size() == 1);
    auto & st = pg.state_dict.begin()->second;
    assert(st.state & OBJ_MISPLACED);
    // The conflicting data copy must be present as outdated, tombstones as good
    int good = 0, outdated = 0;
    for (auto & loc: st.osd_set)
    {
        if (loc.loc_bad & LOC_OUTDATED)
        {
            outdated++;
            assert(loc.osd_num == 1);
        }
        else
        {
            good++;
            assert(loc.osd_num == 2 || loc.osd_num == 3);
        }
    }
    assert(good == 2 && outdated == 1);
    assert(pg.flush_actions.size() == 0);
}

// S4: unstable write v3 raced with a committed tombstone v2 on another OSD:
// target is the tombstone, OSD 2 must be rolled back, the object is unclean+degraded
static void test_unstable_above_tombstone()
{
    printf("-- unstable_above_tombstone\n");
    pg_peering_state_t *ps = new pg_peering_state_t();
    ps->list_results[1] = list_builder().tb(2).result();
    ps->list_results[2] = list_builder().un(3).result();
    ps->list_results[3] = list_builder().tb(2).result();
    pg_t pg = make_pg(ps);
    pg.calc_object_states(0);
    assert(pg.state & PG_ACTIVE);
    assert(pg.state & PG_HAS_UNCLEAN);
    // OSD 2 has no stable data below v3 - roll it back to 0 (nothing to keep)
    assert(pg.flush_actions.size() == 1);
    auto & act = pg.flush_actions.begin()->second;
    assert(pg.flush_actions.begin()->first.osd_num == 2);
    assert(act.rollback && act.rollback_to == 0);
    // Reads must not see the unstable v3
    assert(pg.ver_override.size() == 1);
    assert(pg.ver_override.begin()->second == 2);
}

// S5: a rewrite above a tombstone (v2) cancels the deletion: stable v3 everywhere
// is a normal clean object, the hidden tombstone is not reported by LIST
static void test_rewrite_after_delete()
{
    printf("-- rewrite_after_delete\n");
    pg_peering_state_t *ps = new pg_peering_state_t();
    for (osd_num_t osd = 1; osd <= 3; osd++)
        ps->list_results[osd] = list_builder().st(3).result();
    pg_t pg = make_pg(ps);
    pg.calc_object_states(0);
    assert(pg.state & PG_ACTIVE);
    assert(!(pg.state & (PG_HAS_DEGRADED | PG_HAS_UNCLEAN | PG_HAS_MISPLACED)));
    assert(pg.clean_count == 1);
    assert(pg.state_dict.size() == 0);
}

int main(int argc, char *argv[])
{
    test_clean_tombstone();
    test_incomplete_delete();
    test_delete_wins_at_same_version();
    test_unstable_above_tombstone();
    test_rewrite_after_delete();
    printf("OK: %d scenario(s)\n", 5);
    return 0;
}
