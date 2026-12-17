// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// A node_placement parent cycle must not hang filter_osds_by_root_node.
// Run: node mon/test-root-node-cycle.js

const assert = require('assert');
const child_process = require('child_process');
const { validate_pool_cfg } = require('./pool_config.js');
const { generate_pool_pgs } = require('./pg_gen.js');
const { get_osd_tree, filter_osds_by_root_node } = require('./osd_tree.js');

async function child_main()
{
    // Direct two-node cycle
    const pool_tree = {
        1: { id: '1', level: 'osd', parent: 'rack1', size: 1 },
        rack1: { id: 'rack1', level: 'rack', parent: 'rack2' },
        rack2: { id: 'rack2', level: 'rack', parent: 'rack1' },
    };
    filter_osds_by_root_node({ placement_levels: { rack: 1, host: 100, osd: 101 } }, pool_tree, 'rack1');
    assert.deepEqual(Object.keys(pool_tree).sort(), [ '1', 'rack1', 'rack2' ]);

    // Full generate_pool_pgs with a self-parent rack root_node
    const now = Date.now() + 1000;
    const state = {
        config: {
            pools: { 1: { name: 'p', scheme: 'replicated', pg_size: 1, pg_minsize: 1, pg_count: 1,
                failure_domain: 'host', root_node: 'rack1', max_osd_combinations: 1000 } },
            node_placement: {
                rack1: { level: 'rack', parent: 'rack1' },
                h1: { level: 'host', parent: 'rack1' },
            },
            osd: {}, inode: {},
        },
        osd: {
            stats: {
                1: { size: 1024*1024*1024, host: 'h1', time: now,
                    data_block_size: 131072, bitmap_granularity: 4096, immediate_commit: 'all' },
            },
            state: { 1: { state: 'up' } }, inodestats: {}, space: {},
        },
        pg: { config: { items: {}, hash: null }, state: {}, history: {} },
        history: { last_clean_pgs: { items: {} } }, pgstats: {}, pool: { stats: {} },
    };
    const global_config = { placement_levels: { rack: 1, host: 100, osd: 101 }, osd_out_time: 600 };
    assert.equal(validate_pool_cfg('1', state.config.pools[1], global_config.placement_levels, true), true);
    const ot = get_osd_tree(global_config, state);
    const res = await generate_pool_pgs(state, global_config, '1', ot.osd_tree, ot.levels);
    assert.ok(res && Array.isArray(res.pgs) && res.pgs.length === 1);
    console.log('CHILD_OK');
}

if (process.argv[2] === '--child')
{
    child_main().catch(err => { console.error(err); process.exit(1); });
}
else
{
    const res = child_process.spawnSync(process.execPath, [ __filename, '--child' ], { timeout: 3000, encoding: 'utf8' });
    assert.equal(res.signal, null, 'generate_pool_pgs hung on a node_placement parent cycle');
    assert.equal(res.status, 0, res.stderr || res.stdout);
    assert.ok(!res.error, res.error && res.error.message);
    assert.ok(res.stdout.includes('CHILD_OK'), res.stdout);
    console.log('OK');
}
