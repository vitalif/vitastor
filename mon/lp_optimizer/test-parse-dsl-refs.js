const assert = require('assert');
const { random_custom_combinations, index_tree, parse_pg_dsl } = require('./dsl_pgs.js');
const { get_pg_rules, validate_pool_cfg } = require('../pool_config.js');

const tree = index_tree([
    { id: 'h1', level: 'host' },
    { id: 'h2', level: 'host' },
    { id: 'h3', level: 'host' },
    { id: '1', size: 1, level: 'osd', parent: 'h1' },
    { id: '2', size: 1, level: 'osd', parent: 'h1' },
    { id: '3', size: 1, level: 'osd', parent: 'h2' },
    { id: '4', size: 1, level: 'osd', parent: 'h2' },
    { id: '5', size: 1, level: 'osd', parent: 'h3' },
    { id: '6', size: 1, level: 'osd', parent: 'h3' },
]);

function pool_cfg(raw_placement)
{
    return {
        scheme: 'replicated',
        pg_size: 3,
        pg_minsize: 2,
        pg_count: 1,
        max_osd_combinations: 10000,
        name: 'test',
        raw_placement,
    };
}

// Valid references to previous items still parse and generate combinations
assert.deepStrictEqual(
    parse_pg_dsl('any, host!=1, host!=(1,2)'),
    [
        [],
        [ [ 'host', '!=', 1 ] ],
        [ [ 'host', '!=', [ 1, 2 ] ] ],
    ]
);
const expected = [];
for (const a of [ 1, 2 ])
    for (const b of [ 3, 4 ])
        for (const c of [ 5, 6 ])
            expected.push(`pg_${a}_${b}_${c}`);
expected.sort();
assert.deepStrictEqual(
    Object.keys(random_custom_combinations(tree, parse_pg_dsl('any, host!=1, host!=(1,2)'), 100)).sort(),
    expected
);
assert.strictEqual(validate_pool_cfg(1, pool_cfg('any, host!=1, host!=(1,2)'), {}, true), true);

// Self references, future references, wrapping overflow and negative references are rejected
const invalid = [
    'host!=1',
    'any, host!=2',
    'any, host!=(1,2)',
    'any, host!=0',
    'any, host!=(1,0)',
    'any, host!=4294967295',
    'any, host!=(1,4294967295)',
    'any, host!=4294967297',
    'any, host!=(1,4294967297)',
    'any, host!=999999999999999999999999999999',
    'any, host!=-1',
    'host=-1',
];
for (const dsl of invalid)
{
    assert.throws(() => parse_pg_dsl(dsl), undefined, `expected rejection: ${dsl}`);
    assert.ok(!get_pg_rules(1, pool_cfg(dsl), {}, true), `expected no rules: ${dsl}`);
    assert.strictEqual(validate_pool_cfg(1, pool_cfg(dsl), {}, true), false, `expected invalid cfg: ${dsl}`);
}

console.log('OK');
