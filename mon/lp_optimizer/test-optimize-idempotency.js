// Tests for optimize_change idempotent shortcut
// Cluster: 10 hosts x 6 OSDs (60 OSDs), 1024 PGs, EC 4+2 and Rep3

const assert = require('assert');
const { fold_failure_domains, unfold_failure_domains, fold_prev_pgs } = require('./fold.js');
const DSL = require('./dsl_pgs.js');
const LPOptimizer = require('./lp_optimizer.js');

function make_cluster_nodes(num_hosts = 10, osds_per_host = 6)
{
    const nodes = [];
    let osd_id = 1;
    for (let h = 1; h <= num_hosts; h++)
    {
        const host = `host${h}`;
        nodes.push({ id: host, level: 'host', parent: 'root' });
        for (let d = 1; d <= osds_per_host; d++)
        {
            nodes.push({ id: osd_id++, level: 'osd', size: 1, parent: host });
        }
    }
    return nodes;
}

function osd_weights_map(nodes)
{
    return nodes.reduce((a, c) => { if (c.level === 'osd') a[c.id] = c.size; return a; }, {});
}

function calc_osd_eff(pgs, weights, pg_minsize, pg_effsize)
{
    const tw = Object.values(weights).reduce((a, c) => a + c, 0);
    return (pg_effsize * LPOptimizer.pg_list_space_efficiency(pgs, weights, pg_minsize, 1) / tw * 100).toFixed(2) + '%';
}

function calc_move_pct(res, pg_count, pg_size)
{
    return (res.osd_differs / (pg_count * pg_size) * 100).toFixed(2) + '%';
}

async function test_pool({ label, pg_size, pg_minsize, ordered })
{
    const nodes = make_cluster_nodes(10, 6);
    const rules = DSL.parse_level_indexes({ host: '123456'.slice(0, pg_size) }, [ 'host', 'osd' ]);
    const pg_count = 1024;
    const { nodes: f, leaves } = fold_failure_domains(nodes, rules);
    const fw = f.reduce((a, c) => { if (Number(c.id)) a[c.id] = c.size; return a; }, {});

    const init = await LPOptimizer.optimize_initial({
        osd_weights: fw,
        combinator: new DSL.RuleCombinator(f, rules, 10000, ordered),
        pg_size, pg_count, pg_minsize, ordered,
    });
    assert.strictEqual(init.int_pgs.length, pg_count);
    const init_u = unfold_failure_domains(init.int_pgs, null, leaves);
    const prev_folded = fold_prev_pgs(init_u, leaves);
    const host10_id = Object.keys(leaves).find(id => leaves[id].some(o => o.parent === 'host10'));

    const run_change = weights => LPOptimizer.optimize_change({
        prev_pgs: prev_folded,
        osd_weights: weights,
        combinator: new DSL.RuleCombinator(f, rules, 10000, ordered),
        pg_size, pg_minsize, ordered,
    });

    // 1. Idempotent shortcut: unchanged topology and weights should hit shortcut with 0 movement
    const res_keep = await run_change(fw);
    const res_keep_u = unfold_failure_domains(res_keep.int_pgs, init_u, leaves);
    assert.strictEqual(res_keep.differs, 0, 'Idempotent shortcut should have 0 differs');
    assert.strictEqual(res_keep.osd_differs, 0, 'Idempotent shortcut should have 0 osd_differs');
    assert.deepStrictEqual(res_keep_u, init_u, 'Idempotent shortcut should preserve unfolded PGs');
    console.log(`test_idempotent_shortcut (10x6, 1024PG, ${label}): PASS | OSD space_eff=${calc_osd_eff(res_keep_u, osd_weights_map(nodes), pg_minsize, res_keep.pg_effsize)}, movement=${calc_move_pct(res_keep, pg_count, pg_size)} (${res_keep.differs} PGs)`);

    // 2. Zero weight: host10 stays in tree with weight 0 -> must bypass shortcut and drain host10
    const res_zero = await run_change({ ...fw, [host10_id]: 0 });
    assert.ok(res_zero.differs > 0, 'Zero-weight node must bypass shortcut and trigger movement');
    assert.ok(res_zero.int_pgs.every(pg => !pg.includes(host10_id) && !pg.includes(Number(host10_id))), 'Drained node must have 0 PGs');
    const nodes_live = nodes.filter(n => n.parent !== 'host10');
    const res_zero_u = unfold_failure_domains(res_zero.int_pgs, init_u, leaves);
    console.log(`test_no_shortcut_zero_weight (10x6, 1024PG, ${label}): PASS | OSD space_eff=${calc_osd_eff(res_zero_u, osd_weights_map(nodes_live), pg_minsize, res_zero.pg_effsize)}, movement=${calc_move_pct(res_zero, pg_count, pg_size)} (${res_zero.differs} PGs)`);

    // 3. Weight change: halving host10 weight exceeds tolerance -> must bypass shortcut and rebalance via LP
    const res_half = await run_change({ ...fw, [host10_id]: fw[host10_id] / 2 });
    assert.ok(res_half.differs > 0, 'Weight change exceeding load tolerance must bypass shortcut');
    const nodes_half = nodes.map(n => (n.parent === 'host10' ? { ...n, size: 0.5 } : n));
    const res_half_u = unfold_failure_domains(res_half.int_pgs, init_u, leaves);
    console.log(`test_no_shortcut_weight_change (10x6, 1024PG, ${label}): PASS | OSD space_eff=${calc_osd_eff(res_half_u, osd_weights_map(nodes_half), pg_minsize, res_half.pg_effsize)}, movement=${calc_move_pct(res_half, pg_count, pg_size)} (${res_half.differs} PGs)`);
}

async function run()
{
    await test_pool({ label: 'EC 4+2', pg_size: 6, pg_minsize: 4, ordered: true });
    await test_pool({ label: 'Rep3', pg_size: 3, pg_minsize: 2, ordered: false });
}

run().catch(err => { console.error(err); process.exit(1); });
