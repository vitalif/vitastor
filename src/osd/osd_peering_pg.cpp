// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include <unordered_map>
#include "osd_peering_pg.h"

struct obj_ver_role
{
    object_id oid;
    uint64_t version;
    osd_num_t osd_num;
    bool is_stable: 1;
    bool is_tomb: 1;
};

inline bool operator < (const obj_ver_role & a, const obj_ver_role & b)
{
    // ORDER BY inode ASC, stripe & ~STRIPE_MASK ASC, version DESC, role ASC, osd_num ASC
    return a.oid.inode < b.oid.inode || a.oid.inode == b.oid.inode && (
        (a.oid.stripe & ~STRIPE_MASK) < (b.oid.stripe & ~STRIPE_MASK) ||
        (a.oid.stripe & ~STRIPE_MASK) == (b.oid.stripe & ~STRIPE_MASK) && (
            a.version > b.version ||
            a.version == b.version && (
                a.oid.stripe < b.oid.stripe ||
                a.oid.stripe == b.oid.stripe && a.osd_num < b.osd_num
            )
        )
    );
}

// A sorted run of one OSD's object list
struct obj_ver_run_t
{
    obj_ver_id *cur, *end;
    osd_num_t osd_num;
    bool is_stable, is_tomb;

    obj_ver_role head() const
    {
        return { .oid = cur->oid, .version = cur->version, .osd_num = osd_num, .is_stable = is_stable, .is_tomb = is_tomb };
    }
};

// Merges object lists in the walk order: copying and sorting millions of versions takes seconds
struct obj_ver_merge_t
{
    std::vector<obj_ver_run_t> runs;
    std::vector<obj_ver_run_t*> heap;

    static bool run_after(const obj_ver_run_t *a, const obj_ver_run_t *b)
    {
        return b->head() < a->head();
    }

    void add(osd_num_t osd_num, obj_ver_id *buf, uint64_t n, bool is_stable, bool is_tomb)
    {
        // Same OSD in a run, so osd_num doesn't take part in the order
        auto less = [](const obj_ver_id & a, const obj_ver_id & b)
        {
            return (obj_ver_role){ .oid = a.oid, .version = a.version } < (obj_ver_role){ .oid = b.oid, .version = b.version };
        };
        size_t first = runs.size();
        uint64_t start = 0;
        for (uint64_t i = 1; i <= n; i++)
        {
            if (i == n || less(buf[i], buf[i-1]))
            {
                if (runs.size()-first >= 16)
                {
                    // Not a few sorted runs (the new store lists objects unordered): sort it
                    runs.resize(first);
                    std::sort(buf, buf+n, less);
                    runs.push_back({ .cur = buf, .end = buf+n, .osd_num = osd_num, .is_stable = is_stable, .is_tomb = is_tomb });
                    return;
                }
                runs.push_back({ .cur = buf+start, .end = buf+i, .osd_num = osd_num, .is_stable = is_stable, .is_tomb = is_tomb });
                start = i;
            }
        }
    }

    void start()
    {
        heap.clear();
        for (auto & run: runs)
            heap.push_back(&run);
        std::make_heap(heap.begin(), heap.end(), run_after);
    }

    bool next(obj_ver_role & ov)
    {
        if (!heap.size())
            return false;
        std::pop_heap(heap.begin(), heap.end(), run_after);
        auto run = heap.back();
        ov = run->head();
        run->cur++;
        if (run->cur < run->end)
            std::push_heap(heap.begin(), heap.end(), run_after);
        else
            heap.pop_back();
        return true;
    }
};

struct obj_piece_ver_t
{
    uint64_t max_ver = 0;
    uint64_t stable_ver = 0;
    uint64_t max_target = 0;
};

struct pg_obj_state_check_t
{
    pg_t *pg;
    bool replicated = false;
    obj_ver_merge_t merge;
    // Versions of the current object
    std::vector<obj_ver_role> list;
    int list_pos;
    int obj_start = 0, obj_end = 0, ver_start = 0, ver_end = 0;
    object_id oid = { 0 };
    uint64_t max_ver = 0;
    uint64_t last_ver = 0;
    uint64_t target_ver = 0;
    uint64_t n_copies = 0, has_roles = 0, n_roles = 0, n_stable = 0, n_mismatched = 0;
    uint64_t n_unstable = 0, n_invalid = 0;
    bool target_tomb = false;
    pg_osd_set_t osd_set;
    int log_level;

    void walk();
    void check_object();
    void start_object();
    void handle_version();
    void finish_object();
};

void pg_obj_state_check_t::walk()
{
    pg->clean_count = 0;
    pg->total_count = 0;
    pg->state = 0;
    obj_ver_role ov;
    merge.start();
    while (merge.next(ov))
    {
        if (list.size() && (list[0].oid.inode != ov.oid.inode ||
            (list[0].oid.stripe & ~STRIPE_MASK) != (ov.oid.stripe & ~STRIPE_MASK)))
        {
            check_object();
        }
        list.push_back(ov);
    }
    if (list.size())
    {
        check_object();
    }
    if (pg->state & PG_HAS_INVALID)
    {
        // Stop PGs with "invalid" objects
        pg->state = PG_INCOMPLETE | PG_HAS_INVALID;
        return;
    }
    if (pg->pg_cursize < pg->pg_size)
    {
        // Activate as degraded
        // Current OSD set will be added into target_history on first write
        pg->state |= PG_DEGRADED;
    }
    pg->state |= PG_ACTIVE;
    if (pg->cur_peers.size() < pg->all_peers.size())
    {
        pg->state |= PG_LEFT_ON_DEAD;
    }
}

void pg_obj_state_check_t::check_object()
{
    list_pos = 0;
    start_object();
    for (; list_pos < list.size(); list_pos++)
    {
        handle_version();
    }
    finish_object();
    list.clear();
}

void pg_obj_state_check_t::start_object()
{
    obj_start = list_pos;
    oid = { .inode = list[list_pos].oid.inode, .stripe = list[list_pos].oid.stripe & ~STRIPE_MASK };
    last_ver = max_ver = list[list_pos].version;
    target_ver = 0;
    ver_start = list_pos;
    has_roles = n_copies = n_roles = n_stable = n_mismatched = 0;
    n_unstable = n_invalid = 0;
}

void pg_obj_state_check_t::handle_version()
{
    // A version becomes target if it's stable (possibly acked) or unstable but recoverable.
    // A higher threshold than the history check (pg_data_size) would let a peering without
    // some holders roll back a version already stabilized on them; holders of unstable
    // target versions go to the history, so such a peering doesn't activate instead
    if (!target_ver && last_ver != list[list_pos].version && (n_stable > 0 || n_roles >= pg->pg_data_size))
    {
        target_ver = last_ver;
        ver_end = list_pos;
    }
    if (!target_ver)
    {
        if (last_ver != list[list_pos].version)
        {
            ver_start = list_pos;
            has_roles = n_copies = n_roles = n_stable = n_mismatched = 0;
            last_ver = list[list_pos].version;
        }
        unsigned replica = (list[list_pos].oid.stripe & STRIPE_MASK);
        n_copies++;
        if (replicated && replica > 0 || replica >= pg->pg_size)
        {
            printf("Object %jx:%jx has invalid chunk number: %u > %ju\n", list[list_pos].oid.inode,
                list[list_pos].oid.stripe, replica, replicated ? 0 : pg->pg_size);
            n_invalid++;
        }
        else
        {
            if (list[list_pos].is_stable)
            {
                n_stable++;
            }
            if (replicated)
            {
                int i;
                for (i = 0; i < pg->cur_set.size(); i++)
                {
                    if (pg->cur_set[i] == list[list_pos].osd_num)
                    {
                        break;
                    }
                }
                if (i == pg->cur_set.size())
                {
                    n_mismatched++;
                }
            }
            else
            {
                if (pg->cur_set[replica] != list[list_pos].osd_num)
                {
                    n_mismatched++;
                }
                if (!(has_roles & ((uint64_t)1 << replica)))
                {
                    has_roles = has_roles | ((uint64_t)1 << replica);
                    n_roles++;
                }
            }
        }
    }
    if (!list[list_pos].is_stable)
    {
        n_unstable++;
    }
}

void pg_obj_state_check_t::finish_object()
{
    if (!target_ver && (n_stable > 0 || n_roles >= pg->pg_data_size))
    {
        // Stable (possibly acked) or recoverable unstable - see handle_version()
        target_ver = last_ver;
        ver_end = list_pos;
    }
    obj_end = list_pos;
    target_tomb = false;
    if (target_ver)
    {
        for (int i = ver_start; i < ver_end; i++)
        {
            if (list[i].is_tomb)
            {
                target_tomb = true;
                break;
            }
        }
    }
    // Remember the decision
    uint64_t state = 0;
    if (n_invalid > 0)
    {
        // It's not allowed to change the replication scheme for a pool other than by recreating it
        // So we must bring the PG offline
        state = OBJ_INCOMPLETE;
        pg->state |= PG_HAS_INVALID;
        pg->total_count++;
        return;
    }
    if (n_unstable > 0)
    {
        pg->state |= PG_HAS_UNCLEAN;
        std::unordered_map<obj_piece_id_t, obj_piece_ver_t> pieces;
        bool stabilize_target = false;
        for (int i = obj_start; i < obj_end; i++)
        {
            auto & pcs = pieces[(obj_piece_id_t){ .oid = list[i].oid, .osd_num = list[i].osd_num }];
            if (!pcs.max_ver)
            {
                pcs.max_ver = list[i].version;
            }
            if (list[i].is_stable && !pcs.stable_ver)
            {
                pcs.stable_ver = list[i].version;
            }
            if (list[i].version <= target_ver && !pcs.max_target)
            {
                pcs.max_target = list[i].version;
            }
        }
        for (auto pp: pieces)
        {
            auto & pcs = pp.second;
            if (pcs.stable_ver < pcs.max_ver)
            {
                auto & act = pg->flush_actions[pp.first];
                // osd_set doesn't include rollback/stable states, so don't include them in the state code either
                if (pcs.max_ver > target_ver)
                {
                    act.rollback = true;
                    act.rollback_to = pcs.max_target;
                }
                if (pcs.stable_ver < (pcs.max_ver > target_ver ? pcs.max_target : pcs.max_ver))
                {
                    act.make_stable = true;
                    act.stable_to = pcs.max_ver > target_ver ? pcs.max_target : pcs.max_ver;
                    stabilize_target = stabilize_target || act.stable_to == target_ver;
                }
            }
        }
        if (stabilize_target)
        {
            // The flush stabilizes the target version one OSD at a time. Put the OSDs holding
            // it into the history, so that a peering without some of them doesn't roll it back
            std::vector<osd_num_t> holders;
            for (int i = ver_start; i < ver_end; i++)
            {
                holders.push_back(list[i].osd_num);
            }
            std::sort(holders.begin(), holders.end());
            holders.erase(std::unique(holders.begin(), holders.end()), holders.end());
            auto it = std::lower_bound(pg->target_history.begin(), pg->target_history.end(), holders);
            if (it == pg->target_history.end() || *it != holders)
            {
                pg->target_history.insert(it, holders);
            }
        }
    }
    if (!target_ver)
    {
        return;
    }
    if (!target_tomb && !replicated && n_roles < pg->pg_data_size)
    {
        if (log_level > 1)
        {
            printf("Object is incomplete: %jx:%jx version=%ju/%ju\n", oid.inode, oid.stripe, target_ver, max_ver);
        }
        state = OBJ_INCOMPLETE;
        pg->state = pg->state | PG_HAS_INCOMPLETE;
    }
    else if (!target_tomb && (replicated ? n_copies : n_roles) < pg->pg_cursize)
    {
        if (log_level > 1)
        {
            printf("Object is degraded: %jx:%jx version=%ju/%ju\n", oid.inode, oid.stripe, target_ver, max_ver);
        }
        state = OBJ_DEGRADED;
        pg->state = pg->state | PG_HAS_DEGRADED;
    }
    else if (n_mismatched > 0)
    {
        if (log_level > 2)
        {
            printf("Object is misplaced: %jx:%jx version=%ju/%ju\n", oid.inode, oid.stripe, target_ver, max_ver);
        }
        state |= OBJ_MISPLACED;
        pg->state = pg->state | PG_HAS_MISPLACED;
    }
    if (target_tomb)
    {
        state |= OBJ_TOMB;
        pg->state = pg->state | PG_HAS_TOMB;
    }
    if (log_level > 1 && (state & (OBJ_INCOMPLETE | OBJ_DEGRADED)) ||
        log_level > 2 && (state & OBJ_MISPLACED))
    {
        for (int i = obj_start; i < obj_end; i++)
        {
            printf("v%ju present on: osd %ju, role %jd%s\n", list[i].version, list[i].osd_num,
                (list[i].oid.stripe & STRIPE_MASK),
                list[i].is_tomb ? " (tombstone)" : (list[i].is_stable ? " (stable)" : ""));
        }
    }
    pg->total_count++;
    if (target_tomb)
    {
        osd_set.clear();
        for (int i = ver_start; i < ver_end; i++)
        {
            if (list[i].is_tomb)
            {
                // Data copies at the tombstone version don't count as target copies
                osd_set.push_back((pg_obj_loc_t){
                    .role = (list[i].oid.stripe & STRIPE_MASK),
                    .osd_num = list[i].osd_num,
                    .loc_bad = target_tomb ? (uint32_t)LOC_TOMB : 0,
                });
            }
        }
        for (int i = ver_start; i < ver_end; i++)
        {
            if (!list[i].is_tomb)
            {
                // Data copies at the tombstone version count as outdated
                osd_set.push_back((pg_obj_loc_t){
                    .role = (list[i].oid.stripe & STRIPE_MASK),
                    .osd_num = list[i].osd_num,
                    .loc_bad = LOC_OUTDATED,
                });
                if (!(state & (OBJ_INCOMPLETE | OBJ_DEGRADED)))
                {
                    state |= OBJ_MISPLACED;
                    pg->state = pg->state | PG_HAS_MISPLACED;
                }
            }
        }
    }
    else if (state != 0 || ver_end < obj_end)
    {
        osd_set.clear();
        for (int i = ver_start; i < ver_end; i++)
        {
            osd_set.push_back((pg_obj_loc_t){
                .role = (list[i].oid.stripe & STRIPE_MASK),
                .osd_num = list[i].osd_num,
                .loc_bad = target_tomb ? (uint32_t)LOC_TOMB : 0,
            });
        }
    }
    if (ver_end < obj_end)
    {
        // The state lists every OSD with any version of the object, each role on an OSD once.
        // Older pieces on their target OSDs are listed too: if the target version is lost, they're all that is left
        for (int i = ver_end; i < obj_end; i++)
        {
            int j;
            for (j = 0; j < osd_set.size(); j++)
            {
                // Only the same role at the same OSD subsumes this copy: an older
                // version of the same piece on the same OSD is behind the target.
                // The same OSD holding this piece at another role is a stale copy
                // it must not be forgotten - deletes and cleanup have to reach it
                if (osd_set[j].osd_num == list[i].osd_num &&
                    osd_set[j].role == (list[i].oid.stripe & STRIPE_MASK))
                {
                    break;
                }
            }
            if (j >= osd_set.size())
            {
                osd_set.push_back((pg_obj_loc_t){
                    .role = (list[i].oid.stripe & STRIPE_MASK),
                    .osd_num = list[i].osd_num,
                    .loc_bad = LOC_OUTDATED,
                });
                if (!(state & (OBJ_INCOMPLETE | OBJ_DEGRADED)))
                {
                    state |= OBJ_MISPLACED;
                    pg->state = pg->state | PG_HAS_MISPLACED;
                }
            }
        }
    }
    if (target_ver < max_ver)
    {
        pg->ver_override[oid] = target_ver;
    }
    if (state == 0)
    {
        pg->clean_count++;
    }
    else
    {
        pg->add_object_to_state(oid, state, osd_set);
    }
}

pg_osd_set_state_t* pg_t::add_object_to_state(const object_id oid, const uint64_t state, const pg_osd_set_t & osd_set)
{
    auto it = state_dict.find(osd_set);
    if (it == state_dict.end())
    {
        std::vector<osd_num_t> read_target;
        bool found = false;
        uint32_t bad_mask = (LOC_OUTDATED | LOC_CORRUPTED);
retry:
        if (scheme == POOL_SCHEME_REPLICATED)
        {
            for (auto & o: osd_set)
            {
                if (!(o.loc_bad & bad_mask))
                {
                    read_target.push_back(o.osd_num);
                    found = true;
                }
            }
            if (read_target.size() < pg_size)
            {
                // FIXME: This is because we then use .data() and assume it's at least <pg_size> long
                read_target.resize(pg_size);
            }
        }
        else
        {
            read_target.resize(pg_size);
            for (auto & o: osd_set)
            {
                if (!(o.loc_bad & bad_mask))
                {
                    read_target[o.role] = o.osd_num;
                    found = true;
                }
            }
        }
        if (!found && (bad_mask & LOC_CORRUPTED))
        {
            // Allow to try reading corrupted copies in rare cases when the object is corrupted on all OSDs
            bad_mask = LOC_OUTDATED;
            read_target.clear();
            goto retry;
        }
        state_dict[osd_set] = {
            .read_target = read_target,
            .osd_set = osd_set,
            .state = state,
            .object_count = 1,
        };
        it = state_dict.find(osd_set);
    }
    else
    {
        it->second.object_count++;
    }
    if (state & OBJ_TOMB)
    {
        tomb_objects[oid] = &it->second;
        this->state |= PG_HAS_TOMB;
    }
    else if (state & OBJ_INCONSISTENT)
    {
        inconsistent_objects[oid] = &it->second;
    }
    else if (state & OBJ_INCOMPLETE)
    {
        incomplete_objects[oid] = &it->second;
    }
    else if (state & OBJ_DEGRADED)
    {
        degraded_objects[oid] = &it->second;
    }
    else if (state & OBJ_MISPLACED)
    {
        misplaced_objects[oid] = &it->second;
    }
    return &it->second;
}

// FIXME: Write at least some tests for this function
void pg_t::calc_object_states(int log_level)
{
    pg_obj_state_check_t st;
    st.log_level = log_level;
    st.pg = this;
    st.replicated = (this->scheme == POOL_SCHEME_REPLICATED);
    auto ps = peering_state;
    // Epoch must never go back: base it on the last epoch persisted in etcd, not on 0.
    // Bumped epochs are reported to etcd before any write with a higher version starts,
    // so a recreated object can never allocate versions below its own history
    epoch = reported_epoch;
    for (auto & it: ps->list_results)
    {
        auto n = it.second.total_count;
        auto nstab = std::min(it.second.stable_count, n);
        auto ntomb = std::min(it.second.tombstone_count, n-nstab);
        obj_ver_id *buf = it.second.buf;
        for (uint64_t i = 0; i < n; i++)
        {
            if ((buf[i].version >> (64-PG_EPOCH_BITS)) > epoch)
            {
                epoch = (buf[i].version >> (64-PG_EPOCH_BITS));
            }
        }
        // LIST returns [stable][unstable][tombstones]
        st.merge.add(it.first, buf, nstab, true, false);
        st.merge.add(it.first, buf+nstab, n-nstab-ntomb, false, false);
        st.merge.add(it.first, buf+n-ntomb, ntomb, true, true);
    }
    // Walk over merged lists and check object states
    st.walk();
    for (auto & it: ps->list_results)
    {
        free(it.second.buf);
        it.second.buf = NULL;
    }
    ps->list_results.clear();
    if (this->state != PG_ACTIVE)
    {
        assert(epoch != (((uint64_t)1 << PG_EPOCH_BITS)-1));
        epoch++;
    }
    if (log_level > 0)
    {
        std::string osd_set_desc;
        for (auto & osd_num: target_set)
        {
            osd_set_desc += (osd_set_desc == "" ? "" : ", ")+std::to_string(osd_num);
        }
        printf(
            "[PG %u/%u] %ju clean objects on target OSD set %s\n",
            pool_id, pg_num, clean_count, osd_set_desc.c_str()
        );
        for (auto & stp: state_dict)
        {
            osd_set_desc = "";
            for (auto & loc: stp.first)
            {
                osd_set_desc += (osd_set_desc == "" ? "" : ", ")+
                    std::to_string(loc.osd_num)+
                    (st.replicated ? "" : "("+std::to_string(loc.role)+")")+
                    (loc.loc_bad & LOC_OUTDATED ? "(old)" : "")+
                    (loc.loc_bad & LOC_TOMB ? "(tomb)" : "")+
                    (loc.loc_bad & LOC_CORRUPTED ? "(corrupted)" : "")+
                    (loc.loc_bad & LOC_INCONSISTENT ? "(inconsistent)" : "");
            }
            printf("[PG %u/%u] %ju objects on OSD set %s\n", pool_id, pg_num, stp.second.object_count, osd_set_desc.c_str());
        }
    }
    delete ps;
    peering_state = NULL;
}

void pg_t::print_state()
{
    printf(
        "[PG %u/%u] is %s%s%s%s%s%s%s%s%s%s%s%s%s%s%s%s%s%s (%ju objects)\n", pool_id, pg_num,
        (state & PG_STARTING) ? "starting" : "",
        (state & PG_OFFLINE) ? "offline" : "",
        (state & PG_PEERING) ? "peering" : "",
        (state & PG_INCOMPLETE) ? "incomplete" : "",
        (state & PG_ACTIVE) ? "active" : "",
        (state & PG_REPEERING) ? "repeering" : "",
        (state & PG_STOPPING) ? "stopping" : "",
        (state & PG_DEGRADED) ? " + degraded" : "",
        (state & PG_HAS_INCONSISTENT) ? " + has_inconsistent" : "",
        (state & PG_HAS_CORRUPTED) ? " + has_corrupted" : "",
        (state & PG_HAS_INCOMPLETE) ? " + has_incomplete" : "",
        (state & PG_HAS_DEGRADED) ? " + has_degraded" : "",
        (state & PG_HAS_MISPLACED) ? " + has_misplaced" : "",
        (state & PG_HAS_UNCLEAN) ? " + has_unclean" : "",
        (state & PG_HAS_INVALID) ? " + has_invalid" : "",
        (state & PG_HAS_TOMB) ? " + has_tomb" : "",
        (state & PG_LEFT_ON_DEAD) ? " + left_on_dead" : "",
        (state & PG_SCRUBBING) ? " + scrubbing" : "",
        total_count
    );
}

bool pg_t::can_stop()
{
    return inflight == 0 && inflight_locks == 0 && !lock_peers.size() && !flush_batch;
}

bool pg_t::can_repeer()
{
    return inflight == 0 && !flush_batch;
}
