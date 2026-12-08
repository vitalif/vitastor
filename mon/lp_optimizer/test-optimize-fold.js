// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

const assert = require('assert');
const { fold_failure_domains, unfold_failure_domains, adjust_distribution, fold_prev_pgs } = require('./fold.js');
const DSL = require('./dsl_pgs.js');
const LPOptimizer = require('./lp_optimizer.js');
const stableStringify = require('../stable-stringify.js');

async function run()
{
    // Test run adjust_distribution
    console.log('adjust_distribution');
    const rand = [];
    for (let i = 0; i < 100; i++)
    {
        rand.push(1 + Math.floor(10*Math.random()));
        // or rand.push(0);
    }
    const adj = adjust_distribution({ 1: 1, 2: 1, 3: 1, 4: 1, 5: 1, 6: 1, 7: 1, 8: 1, 9: 1, 10: 1 }, rand);
    //console.log(rand.join(' '));
    console.log(rand.reduce((a, c) => { a[c] = (a[c]||0)+1; return a; }, {}));
    //console.log(adj.join(' '));
    console.log(adj.reduce((a, c) => { a[c] = (a[c]||0)+1; return a; }, {}));
    console.log('Movement: '+rand.reduce((a, c, i) => a+(rand[i] != adj[i] ? 1 : 0), 0)+'/'+rand.length);

    console.log('\nfold_failure_domains');
    console.log(JSON.stringify(fold_failure_domains(
        [
            { id: 1,       level: 'osd',  size: 1, parent: 'disk1' },
            { id: 2,       level: 'osd',  size: 2, parent: 'disk1' },
            { id: 'disk1', level: 'disk', parent: 'host1' },
            { id: 'host1', level: 'host', parent: 'dc1' },
            { id: 'dc1',   level: 'dc' },
        ],
        [ [ [ 'dc' ], [ 'host' ] ] ]
    ), 0, 2));

    console.log('\nfold_failure_domains empty rules');
    console.log(JSON.stringify(fold_failure_domains(
        [
            { id: 1,       level: 'osd',  size: 1, parent: 'disk1' },
            { id: 2,       level: 'osd',  size: 2, parent: 'disk1' },
            { id: 'disk1', level: 'disk', parent: 'host1' },
            { id: 'host1', level: 'host', parent: 'dc1' },
            { id: 'dc1',   level: 'dc' },
        ],
        []
    ), 0, 2));

    console.log('\noptimize_folded');
    // 5 DCs, 2 hosts per DC, 10 OSD per host
    const nodes = [];
    for (let i = 1; i <= 100; i++)
    {
        nodes.push({ id: i, level: 'osd', size: 1, parent: 'host'+(1+(0|((i-1)/10))) });
    }
    for (let i = 1; i <= 10; i++)
    {
        nodes.push({ id: 'host'+i, level: 'host', parent: 'dc'+(1+(0|((i-1)/2))) });
    }
    for (let i = 1; i <= 5; i++)
    {
        nodes.push({ id: 'dc'+i, level: 'dc' });
    }

    // Check rules
    const rules = DSL.parse_level_indexes({ dc: '112233', host: '123456' }, [ 'dc', 'host', 'osd' ]);
    assert.deepEqual(rules, [[],[["dc","=",1],["host","!=",[1]]],[["dc","!=",[1]]],[["dc","=",3],["host","!=",[3]]],[["dc","!=",[1,3]]],[["dc","=",5],["host","!=",[5]]]]);

    // Check tree folding
    const { nodes: folded_nodes, leaves: folded_leaves } = fold_failure_domains(nodes, rules);
    const expected_folded = [];
    const expected_leaves = {};
    for (let i = 1; i <= 10; i++)
    {
        expected_folded.push({ id: 100+i, name: 'host'+i, level: 'host', size: 10, parent: 'dc'+(1+(0|((i-1)/2))) });
        expected_leaves[100+i] = [ ...new Array(10).keys() ].map(k => ({ id: 10*(i-1)+k+1, level: 'osd', size: 1, parent: 'host'+i }));
    }
    for (let i = 1; i <= 5; i++)
    {
        expected_folded.push({ id: 'dc'+i, level: 'dc' });
    }
    assert.equal(stableStringify(folded_nodes), stableStringify(expected_folded));
    assert.equal(stableStringify(folded_leaves), stableStringify(expected_leaves));

    // Now optimise it
    console.log('1000 PGs, EC 112233');
    const leaf_weights = folded_nodes.reduce((a, c) => { if (Number(c.id)) { a[c.id] = c.size; } return a; }, {});
    let res = await LPOptimizer.optimize_initial({
        osd_weights: leaf_weights,
        combinator: new DSL.RuleCombinator(folded_nodes, rules, 10000, false),
        pg_size: 6,
        pg_count: 1000,
        ordered: false,
    });
    LPOptimizer.print_change_stats(res, false);
    assert.equal(res.space, 100, 'Initial distribution');

    const unfolded_res = { ...res };
    unfolded_res.int_pgs = unfold_failure_domains(res.int_pgs, null, folded_leaves);
    const osd_weights = nodes.reduce((a, c) => { if (Number(c.id)) { a[c.id] = c.size; } return a; }, {});
    unfolded_res.space = unfolded_res.pg_effsize * LPOptimizer.pg_list_space_efficiency(unfolded_res.int_pgs, osd_weights, 0, 1);
    LPOptimizer.print_change_stats(unfolded_res, false);
    assert.equal(res.space, 100, 'Initial distribution');

    await test_ordered_repeated_hosts();
    await test_ordered_dc_rule();
    test_fold_prev_pgs();
}

function kept_positions(prev, pgs)
{
    return pgs.every((pg, i) => prev[i].every((osd, j) => !pg.includes(osd) || pg[j] == osd));
}

async function test_ordered_repeated_hosts()
{
    console.log('\n32 PGs, 2 OSDs per host (host=112233), ordered: remove hosts 5 and 6');
    const nodes = [];
    for (let i = 1; i <= 12; i++)
        nodes.push({ id: i, level: 'osd', size: 1, parent: 'host'+(1+(0|((i-1)/2))) });
    for (let i = 1; i <= 6; i++)
        nodes.push({ id: 'host'+i, level: 'host' });
    const rules = DSL.parse_level_indexes({ host: '112233' }, [ 'host', 'osd' ]);
    const folded = fold_failure_domains(nodes, rules).nodes;
    const weights = folded.reduce((a, c) => { if (Number(c.id)) { a[c.id] = c.size; } return a; }, {});
    let res = await LPOptimizer.optimize_initial({ osd_weights: weights,
        combinator: new DSL.RuleCombinator(folded, rules, 10000, false), pg_size: 6, pg_count: 32, ordered: false });
    const prev = res.int_pgs;
    const left = folded.filter(n => n.name != 'host5' && n.name != 'host6');
    const combinator = new DSL.RuleCombinator(left, rules, 10000, false);
    res = await LPOptimizer.optimize_change({ prev_pgs: prev, combinator: combinator, pg_size: 6, ordered: true,
        osd_weights: left.reduce((a, c) => { if (Number(c.id)) { a[c.id] = c.size; } return a; }, {}) });
    LPOptimizer.print_change_stats(res, false);
    assert.equal(combinator.check_combinations(res.int_pgs).length, 32, 'New sets follow the placement rule');
    assert(kept_positions(prev, res.int_pgs), 'Surviving hosts keep their positions');
}

async function test_ordered_dc_rule()
{
    console.log('\n32 PGs, 2 DCs x 3 hosts, dc=1122: remove one host in each DC');
    const nodes = [ { id: 'dc1', level: 'dc' }, { id: 'dc2', level: 'dc' } ];
    for (let h = 1; h <= 6; h++)
        nodes.push({ id: 'host'+h, level: 'host', parent: h <= 3 ? 'dc1' : 'dc2' }, { id: h, level: 'osd', size: 1, parent: 'host'+h });
    const rules = DSL.parse_level_indexes({ dc: '1122', host: '1234' }, [ 'dc', 'host', 'osd' ]);
    let res = await LPOptimizer.optimize_initial({ osd_weights: { 1: 1, 2: 1, 3: 1, 4: 1, 5: 1, 6: 1 },
        combinator: new DSL.RuleCombinator(nodes, rules, 10000, false), pg_size: 4, pg_count: 32, ordered: false });
    const prev = res.int_pgs;
    const left = nodes.filter(n => ![ 1, 6, 'host1', 'host6' ].includes(n.id));
    const combinator = new DSL.RuleCombinator(left, rules, 10000, false);
    res = await LPOptimizer.optimize_change({ prev_pgs: prev, combinator: combinator, pg_size: 4, ordered: true,
        osd_weights: { 2: 1, 3: 1, 4: 1, 5: 1 } });
    LPOptimizer.print_change_stats(res, false);
    assert.equal(combinator.check_combinations(res.int_pgs).length, 32, 'New sets follow the DC rule');
    assert(kept_positions(prev, res.int_pgs), 'Surviving OSDs keep their positions under a positional rule');
}

function test_fold_prev_pgs()
{
    console.log('\nfold_prev_pgs');
    // 3 nodes with 2 OSDs each (1-6); OSD 6 is down, so max_prev_osd is 6 and folded host IDs start at 7 (7, 8, 9)
    const node_list = [
        { id: 1, level: 'osd', size: 1, parent: 'host1' },
        { id: 2, level: 'osd', size: 1, parent: 'host1' },
        { id: 3, level: 'osd', size: 1, parent: 'host2' },
        { id: 4, level: 'osd', size: 1, parent: 'host2' },
        { id: 5, level: 'osd', size: 1, parent: 'host3' },
        { id: 'host1', level: 'host' },
        { id: 'host2', level: 'host' },
        { id: 'host3', level: 'host' },
    ];
    const prev_pgs = [
        [1, 3, 5],
        [2, 4, 6],
    ];
    const max_prev_osd = prev_pgs.reduce((a, pg) => pg.reduce((m, id) => m < (0|id) ? (0|id) : m, a), 0);
    const { leaves: extracted_nodes } = fold_failure_domains(node_list, [], max_prev_osd);
    const folded_prev = fold_prev_pgs(prev_pgs, extracted_nodes);
    assert.deepStrictEqual(folded_prev, [
        ['7', '8', '9'],
        ['7', '8', 6],
    ]);

    // No folding (e.g. failure_domain: 'osd', extracted_nodes is empty): keep all OSDs unchanged
    assert.deepStrictEqual(fold_prev_pgs(prev_pgs, {}), [
        [1, 3, 5],
        [2, 4, 6],
    ]);
}

run().catch(console.error);
