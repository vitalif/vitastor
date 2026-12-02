// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

const { compat } = require('./simple_pgs.js');
const LPOptimizer = require('./lp_optimizer.js');

async function run()
{
    const osd_tree = {
        100: { 1: 1 },
        200: { 2: 1 },
        300: { 3: 1 },
    };

    let res;

    console.log('16 PGs, size=3');
    res = await LPOptimizer.optimize_initial(compat({ osd_tree, pg_size: 3, pg_count: 16, ordered: false }));
    LPOptimizer.print_change_stats(res, false);
    assert(res.space == 3, 'Initial distribution');
    console.log('\nChange size to 2');
    res = await LPOptimizer.optimize_change(compat({ prev_pgs: res.int_pgs, osd_tree, pg_size: 2, ordered: false }));
    LPOptimizer.print_change_stats(res, false);
    assert(res.space >= 3*14/16 && res.osd_differs == 0, 'Redistribution');
    console.log('\nRemove OSD 3');
    const no3_tree = { ...osd_tree };
    delete no3_tree['300'];
    res = await LPOptimizer.optimize_change(compat({ prev_pgs: res.int_pgs, osd_tree: no3_tree, pg_size: 2, ordered: false }));
    LPOptimizer.print_change_stats(res, false);
    assert(res.space == 2, 'Redistribution after OSD removal');

    await test_ordered_remove_hosts();
    await test_ordered_undersized();
    await test_ordered_two_new_items();

    console.log('\n16 PGs, size=3, ordered');
    res = await LPOptimizer.optimize_initial(compat({ osd_tree, pg_size: 3, pg_count: 16, ordered: true }));
    LPOptimizer.print_change_stats(res, false);
    assert(res.space == 3, 'Initial distribution');
    console.log('\nChange size to 2, ordered');
    res = await LPOptimizer.optimize_change(compat({ prev_pgs: res.int_pgs, osd_tree, pg_size: 2, ordered: true }));
    LPOptimizer.print_change_stats(res, false);
    assert(res.space >= 3*14/16 && res.osd_differs < 8, 'Redistribution');
}

function host_tree(hosts)
{
    const tree = {};
    for (let h = 1; h <= hosts; h++)
        tree[h*100] = { [h]: 1 };
    return tree;
}

function kept_positions(prev, pgs)
{
    return pgs.every((pg, i) => prev[i].every((osd, j) => !pg.includes(osd) || pg[j] == osd));
}

async function test_ordered_remove_hosts()
{
    console.log('\n32 PGs, 6 hosts, size=4, ordered: remove hosts 5 and 6');
    let res = await LPOptimizer.optimize_initial(compat({ osd_tree: host_tree(6), pg_size: 4, pg_count: 32, ordered: true }));
    const prev = res.int_pgs;
    // OSD numbers as in etcd after an osd_set rewrite: the result keeps the optimizer's own items
    res = await LPOptimizer.optimize_change(compat({ prev_pgs: prev.map(pg => pg.map(Number)), osd_tree: host_tree(4), pg_size: 4, ordered: true }));
    LPOptimizer.print_change_stats(res, false);
    assert(kept_positions(prev, res.int_pgs), 'Surviving OSDs keep their positions');
    assert(res.int_pgs.every(pg => pg.every(osd => typeof osd == 'string')), 'Items are the optimizer\'s strings');
    assert(res.int_pgs.every(pg => pg.slice().sort().join() == '1,2,3,4'), 'Every PG has all 4 hosts left');
}

async function test_ordered_undersized()
{
    console.log('\n32 PGs, 6 hosts, size=6, ordered: remove host 6 (undersized)');
    let res = await LPOptimizer.optimize_initial(compat({ osd_tree: host_tree(6), pg_size: 6, pg_count: 32, ordered: true }));
    const prev = res.int_pgs;
    res = await LPOptimizer.optimize_change(compat({ prev_pgs: prev, osd_tree: host_tree(5), pg_size: 6, ordered: true }));
    assert(kept_positions(prev, res.int_pgs), 'Undersized PGs: surviving OSDs keep their positions');
}

async function test_ordered_two_new_items()
{
    console.log('\n32 PGs, 7 hosts, size=6, ordered: remove hosts 6 and 7 (a new host and NO_OSD per PG)');
    let res = await LPOptimizer.optimize_initial(compat({ osd_tree: host_tree(7), pg_size: 6, pg_count: 32, ordered: true }));
    const prev = res.int_pgs;
    res = await LPOptimizer.optimize_change(compat({ prev_pgs: prev, osd_tree: host_tree(5), pg_size: 6, ordered: true }));
    assert(kept_positions(prev, res.int_pgs), 'Two new items per PG: surviving OSDs keep their positions');
    const z_first = new Set();
    for (let i = 0; i < res.int_pgs.length; i++)
    {
        const vacated = [ prev[i].indexOf('6'), prev[i].indexOf('7') ].sort((a, b) => a-b);
        if (vacated[0] >= 0)
            z_first.add(res.int_pgs[i][vacated[0]] == 'Z');
    }
    assert(z_first.size == 2, 'Two new items per PG: rotated over the vacated positions');
}

function assert(cond, txt)
{
    if (!cond)
    {
        throw new Error((txt||'test')+' failed');
    }
}

run().catch(console.error);
