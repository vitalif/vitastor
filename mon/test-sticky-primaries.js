// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// Primary OSD choice with and without sticky_primaries. Run: node mon/test-sticky-primaries.js

const assert = require('assert');
const { recheck_primary, save_new_pgs_txn, count_primaries } = require('./pg_gen.js');

const HOSTS = 6, PER_HOST = 16;
let stored_primary = (osd_num) => osd_num;
const host_osds = (h) => Array.from({ length: PER_HOST }, (_, i) => h*PER_HOST+i+1);

function up_except(down)
{
    const up = {};
    for (let osd = 1; osd <= HOSTS*PER_HOST; osd++)
        up[osd] = true;
    for (const osd of down)
        delete up[osd];
    return up;
}

// EC 4+2 over 6 hosts, one OSD of each host per PG, primaries picked from scratch
function make_state(pg_count, global_config)
{
    const state = {
        config: { pools: { 1: { name: 'ec', scheme: 'ec', pg_size: 6, parity_chunks: 2, pg_minsize: 4,
            pg_count, failure_domain: 'host' } } },
        pg: { config: { items: { 1: {} } } },
    };
    for (let pg = 1; pg <= pg_count; pg++)
    {
        const osd_set = [];
        for (let h = 0; h < HOSTS; h++)
            osd_set.push(host_osds((h + pg) % HOSTS)[(Math.floor(pg / HOSTS) * 7 + h) % PER_HOST]);
        state.pg.config.items[1][pg] = { osd_set, primary: 0 };
    }
    state.pg.config = recheck_primary(state, global_config, up_except([]), {});
    for (const pg in state.pg.config.items[1])
        state.pg.config.items[1][pg].primary = stored_primary(state.pg.config.items[1][pg].primary);
    return state;
}

function spread(pg_config, up_osds)
{
    const counts = count_primaries(pg_config)[1] || {};
    const all = Object.keys(up_osds).map(osd => counts[osd]||0);
    return { max: Math.max(...all), min: Math.min(...all) };
}

function moves(old_cfg, new_cfg)
{
    return Object.keys((new_cfg||{ items: { 1: {} } }).items[1])
        .filter(pg => old_cfg.items[1][pg].primary != new_cfg.items[1][pg].primary)
        .map(pg => ({ pg, from: old_cfg.items[1][pg].primary, to: new_cfg.items[1][pg].primary }));
}

// One host goes down and comes back
function host_restart(global_config)
{
    const state = make_state(1024, global_config);
    const start = spread(state.pg.config, up_except([]));
    const down = up_except(host_osds(4));
    const failed = recheck_primary(state, global_config, down, {});
    const away = moves(state.pg.config, failed);
    assert(away.length > 0 && away.every(m => down[m.to]));
    const from_live = away.filter(m => down[m.from]).length;
    const after_fail = spread(failed, down);
    state.pg.config = failed;
    const back = moves(state.pg.config, recheck_primary(state, global_config, up_except([]), {}));
    console.log(`sticky_primaries=${!!global_config.sticky_primaries}: primaries per OSD max ${start.max} min ${start.min}; `+
        `host down: ${away.length} moved (${from_live} of them live), max ${after_fail.max}; host back: ${back.length} moved`);
    return { start, after_fail, from_live, back };
}

function test_host_restart()
{
    const old = host_restart({});
    assert(old.back.length > 0, 'without the option primaries move back');
    const sticky = host_restart({ sticky_primaries: true });
    assert(sticky.start.max - sticky.start.min <= 1, 'primaries picked from scratch differ by at most 1 per OSD');
    assert(sticky.start.max <= old.start.max);
    assert.equal(sticky.from_live, 0, 'only primaries of the failed host move');
    assert(sticky.after_fail.max <= Math.ceil(1024 / (HOSTS-1) / PER_HOST) + 2, 'dead primaries go to the least loaded OSDs');
    assert.equal(sticky.back.length, 0, 'a live primary stays when the host returns');
}

// A returned host gets no primaries back until the cluster is calm, then they are evened out,
// each OSD getting at most one new primary per pass
function test_rebalance_when_calm()
{
    const cfg = { sticky_primaries: true };
    const state = make_state(1024, cfg);
    const all_up = up_except([]);
    state.pg.config = recheck_primary(state, cfg, up_except(host_osds(4)), {});
    assert(!recheck_primary(state, cfg, all_up, {}), 'nothing moves back by itself');
    const empty = spread(state.pg.config, all_up);
    let passes = 0, moved = 0, cur;
    while ((cur = recheck_primary(state, cfg, all_up, {}, true)))
    {
        const mv = moves(state.pg.config, cur);
        assert.equal(new Set(mv.map(m => m.to)).size, mv.length, 'one new primary per OSD per pass');
        moved += mv.length;
        state.pg.config = cur;
        passes++;
        assert(passes < 30, 'rebalance converges');
    }
    const even = spread(state.pg.config, all_up);
    console.log(`calm rebalance: max ${empty.max} min ${empty.min} -> max ${even.max} min ${even.min}, `+
        `${moved} primaries moved in ${passes} passes`);
    assert(empty.min == 0 && even.min > 0 && even.max - even.min <= 2, 'the returned host gets primaries again');
}

// New OSD sets only move the primaries that left the set
function test_new_sets_keep_primaries()
{
    const state = make_state(64, { sticky_primaries: true });
    const prev_pgs = Object.values(state.pg.config.items[1]).map(c => c.osd_set);
    const new_pgs = prev_pgs.map(s => s.map((osd, i) => i == 1 ? 0 : osd));
    const save_to = {};
    save_new_pgs_txn(save_to, { compare: [], success: [] }, state, '/vitastor', 1, 1, up_except([]), {},
        prev_pgs, new_pgs, [], count_primaries(state.pg.config));
    const mv = moves(state.pg.config, save_to);
    assert(mv.length > 0 && mv.every(m => !save_to.items[1][m.pg].osd_set.some(osd => osd == m.from)));
    assert(Object.values(save_to.items[1]).every(c => c.osd_set.includes(c.primary)), 'a kept primary is saved in the form of its OSD set');
    console.log(`new OSD sets: ${mv.length} primaries moved, only those out of their set`);
}

// Counts shared by the pools of one change stay exact on a PG count change and a pool deletion
function test_counts_on_pg_count_change()
{
    const state = make_state(64, { sticky_primaries: true });
    const prev_pgs = Object.values(state.pg.config.items[1]).map(c => c.osd_set);
    let counts = count_primaries(state.pg.config);
    const save_to = {};
    save_new_pgs_txn(save_to, { compare: [], success: [] }, state, '/vitastor', 1, 1, up_except([]), {},
        prev_pgs, prev_pgs.slice(0, 32), [], counts);
    const want = count_primaries(save_to);
    for (const osd in up_except([]))
        assert.equal(counts[1][osd]||0, want[1][osd]||0, 'OSD '+osd);
    counts = count_primaries(state.pg.config);
    save_new_pgs_txn({}, { compare: [], success: [] }, state, '/vitastor', 1, 1, up_except([]), {},
        prev_pgs, [], [], counts);
    assert(Object.values(counts[1]).every(n => n == 0), 'a deleted pool gives back its primaries');
    console.log('primary counts: exact after a PG count change and a pool deletion');
}

// Pools of different size on 3 hosts x 3 OSDs: after OSD restarts and the calm passes the primaries are even
// in every pool, not just in the sum of pools, whichever pool has the lowest id; a cluster skewed that way
// before the change (host 3 leads no PG of the big pool) is evened out too
function test_several_pools()
{
    const osds = [ 1, 2, 3, 4, 5, 6, 7, 8, 9 ], host = (h) => osds.slice(h*3, h*3+3);
    const up = (down) => osds.reduce((a, osd) => { if (!down.includes(osd)) a[osd] = true; return a; }, {});
    const cfg = { sticky_primaries: true };
    const big = { name: 'ec64', scheme: 'ec', pg_size: 3, parity_chunks: 1, pg_minsize: 2, pg_count: 64 };
    const small = [
        { name: 'ec16', scheme: 'ec', pg_size: 3, parity_chunks: 1, pg_minsize: 2, pg_count: 16 },
        { name: 'rep32', scheme: 'replicated', pg_size: 3, pg_minsize: 2, pg_count: 32 },
    ];
    const restarts = { host: [ host(2) ], rolling: [ host(0), host(1), host(2) ], osd: [ [ 7 ] ], skewed: [ [] ] };
    for (const big_first of [ true, false ])
    {
        for (const restart in restarts)
        {
            const state = { config: { pools: {} }, pg: { config: { items: {} } } };
            (big_first ? [ big, ...small ] : [ ...small, big ]).forEach((pool_cfg, i) =>
            {
                const pool_id = i+1;
                state.config.pools[pool_id] = { ...pool_cfg, failure_domain: 'host' };
                state.pg.config.items[pool_id] = {};
                // One OSD of each host per PG, positions rotated
                for (let pg = 1; pg <= pool_cfg.pg_count; pg++)
                    state.pg.config.items[pool_id][pg] = { primary: 0,
                        osd_set: [ 0, 1, 2 ].map(pos => host((pg + pos) % 3)[(Math.floor(pg / 3) + pos) % 3]) };
                state.pg.config = recheck_primary(state, cfg, up([]), {});
            });
            if (restart == 'skewed')
            {
                for (const pool_id in state.config.pools)
                {
                    const { name, parity_chunks } = state.config.pools[pool_id];
                    for (const pg_cfg of Object.values(state.pg.config.items[pool_id]))
                    {
                        const cand = pg_cfg.osd_set.slice(0, 3 - (parity_chunks||0));
                        pg_cfg.primary = cand.find(osd => name == 'ec64' ? osd < 7 : osd >= 7) || pg_cfg.primary;
                    }
                }
            }
            for (const down of restarts[restart])
            {
                state.pg.config = recheck_primary(state, cfg, up(down), {}) || state.pg.config;
                state.pg.config = recheck_primary(state, cfg, up([]), {}) || state.pg.config;
                let passes = 0, cur;
                while ((cur = recheck_primary(state, cfg, up([]), {}, true)))
                {
                    state.pg.config = cur;
                    assert(++passes < 50, 'rebalance converges');
                }
            }
            for (const pool_id in state.config.pools)
            {
                const { name, pg_count } = state.config.pools[pool_id];
                const items = Object.values(state.pg.config.items[pool_id]);
                const all = osds.map(osd => items.filter(pg_cfg => pg_cfg.primary == osd).length);
                assert(
                    Math.max(...all) <= Math.ceil(pg_count / osds.length) + 1 &&
                    (pg_count < 2*osds.length || Math.min(...all) > 0),
                    `${restart} restart, ${big_first ? 'big pool first' : 'big pool last'}: ${name} primaries ${all.join(' ')}`
                );
            }
        }
    }
    console.log('several pools: primaries even in every pool after host, rolling and single OSD restarts and from a skew');
}

const log = console.log;
console.log = (s) => /^Moving pool/.exec(s) || log(s);
for (const primary_type of [ Number, String ])
{
    stored_primary = primary_type;
    test_host_restart();
    test_rebalance_when_calm();
    test_new_sets_keep_primaries();
}
stored_primary = Number;
test_counts_on_pg_count_change();
test_several_pools();
console.log('OK');
