// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// Rates summed over OSDs that each serve less than 1 op/s. Run: node mon/test-stats-iops.js

const assert = require('assert');
const { sum_op_stats, sum_inode_stats } = require('./stats.js');

// One image read at 0.8 op/s on each of <osds> OSDs, 200 us per op, OSD stats reported every 5 s
function run(osds)
{
    const prev_stats = { osd_stats: {}, osd_diff: {} };
    let res;
    for (let round = 1; round <= 2; round++)
    {
        const st = { count: 4*round, usec: 800*round, bytes: 16384*round };
        const state = {
            config: { pools: { 1: {} }, inode: { 1: { 1: {} } } },
            pool: { stats: {} },
            osd: { state: {}, stats: {}, inodestats: {}, space: {} },
        };
        for (let osd = 1; osd <= osds; osd++)
        {
            state.osd.state[osd] = { state: 'up' };
            state.osd.stats[osd] = { time: 5*round, op_stats: { primary_read: st } };
            state.osd.inodestats[osd] = { 1: { 1: { read: st, write: {}, delete: {} } } };
        }
        res = { stats: sum_op_stats(state.osd, prev_stats), inode: sum_inode_stats(state, prev_stats).inode_stats[1][1] };
    }
    return res;
}

let { stats, inode } = run(48);
// 48 * 0.8 = 38.4 op/s, rounded up
assert.equal(stats.op_stats.primary_read.iops, 39n);
assert.equal(stats.op_stats.primary_read.lat, 200n);
assert.equal(inode.read.iops, 39n);
assert.equal(inode.read.lat, 200n);
({ stats, inode } = run(1));
// Any I/O shows as at least 1 op/s
assert.equal(inode.read.iops, 1n);
assert.equal(inode.read.lat, 200n);
console.log('OK');
