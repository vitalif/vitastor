// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// VitastorAuthFilter maxid and image creation permission checks.
// Run: node mon/test-auth-filter.js

const assert = require('assert');
const VitastorAuthFilter = require('./vitastor_auth_filter.js');

function make_state(kvs)
{
    const state = {};
    for (const [ key, value, mod_revision ] of kvs)
    {
        let cur = state;
        for (const part of key.split('/'))
        {
            cur.children = cur.children || {};
            cur = cur.children[part] = cur.children[part] || {};
        }
        cur.value = value;
        if (mod_revision !== undefined)
        {
            cur.mod_revision = mod_revision;
        }
    }
    return state;
}

function make_filter()
{
    const state = make_state([
        [ '/vitastor/config/pools', JSON.stringify({
            1: { creator_group: 'creators' },
            2: { creator_group: 'creators' },
            3: { creator_group: 'creators' },
        }), 1 ],
        [ '/vitastor/config/user/alice', JSON.stringify({ type: 'client', groups: [ 'creators' ] }), 2 ],
        [ '/vitastor/config/user/bob', JSON.stringify({ type: 'client', groups: [] }), 3 ],
        [ '/vitastor/index/maxid/1', '5', 7 ],
        [ '/vitastor/config/inode/1/5', JSON.stringify({ name: 'bobimg', owner: 'bob', size: 1024 }), 11 ],
    ]);
    return new VitastorAuthFilter({ cfg: {}, etctree: { state } });
}

const ALICE = { username: 'alice' };
const BOB = { username: 'bob' };
const ADMIN = { user_type: 'admin' };

function put(key, value)
{
    return { request_put: { key, value } };
}

// A regular creator can allocate maxid and create an image with a matching CAS check
function test_allow_maxid_create()
{
    const filter = make_filter();
    const txn = {
        compare: [
            { key: '/vitastor/config/inode/1/6', target: 'VERSION', version: 0 },
            { key: '/vitastor/index/image/img1', target: 'VERSION', version: 0 },
            { key: '/vitastor/index/maxid/1', target: 'MOD', mod_revision: '7' },
        ],
        success: [
            put('/vitastor/config/inode/1/6', JSON.stringify({ name: 'img1', owner: 'alice', size: 1024 })),
            put('/vitastor/index/image/img1', JSON.stringify({ id: 6, pool_id: 1 })),
            put('/vitastor/index/maxid/1', '6'),
        ],
    };
    assert(filter.filter_txn(ALICE, txn), 'creator should be allowed to increment maxid and create an image');
    assert.strictEqual(txn.compare[2].mod_revision, '7');
}

// The first image in a pool has no maxid key yet: MOD 0 or VERSION 0 both mean baseline 0
function test_allow_missing_maxid()
{
    const filter = make_filter();
    for (const maxid_compare of [
        { key: '/vitastor/index/maxid/2', target: 'MOD', mod_revision: 0 },
        { key: '/vitastor/index/maxid/3', target: 'VERSION', version: 0 },
    ])
    {
        const pool = maxid_compare.key.substr(22);
        const txn = {
            compare: [
                { key: '/vitastor/config/inode/'+pool+'/1', target: 'VERSION', version: 0 },
                { key: '/vitastor/index/image/img'+pool, target: 'VERSION', version: 0 },
                maxid_compare,
            ],
            success: [
                put('/vitastor/config/inode/'+pool+'/1', JSON.stringify({ name: 'img'+pool, owner: 'alice', size: 1024 })),
                put('/vitastor/index/image/img'+pool, JSON.stringify({ id: 1, pool_id: +pool })),
                put('/vitastor/index/maxid/'+pool, '1'),
            ],
        };
        assert(filter.filter_txn(ALICE, txn), maxid_compare.target+' compare on missing maxid should allow increment to 1');
    }
}

// A stale maxid MOD check is turned into a failing CAS check instead of allowing an unconditional write
function test_stale_maxid_cas()
{
    const filter = make_filter();
    const txn = {
        compare: [
            { key: '/vitastor/index/maxid/1', target: 'MOD', mod_revision: '6' },
        ],
        success: [],
    };
    assert(filter.filter_txn(ALICE, txn), 'stale CAS compare should still be passed to etcd');
    assert.strictEqual(txn.compare[0].mod_revision, '18446744073709551615');
}

// A non-creator cannot authorize maxid compare or create an inode without maxid
function test_deny_non_creator()
{
    const filter = make_filter();
    const with_maxid = {
        compare: [
            { key: '/vitastor/index/maxid/1', target: 'MOD', mod_revision: '7' },
            { key: '/vitastor/config/inode/1/10', target: 'VERSION', version: 0 },
        ],
        success: [
            put('/vitastor/config/inode/1/10', JSON.stringify({ name: 'sneak', owner: 'bob', size: 1024 })),
        ],
    };
    assert.strictEqual(filter.filter_txn(BOB, with_maxid), null,
        'non-creator maxid compare should be denied');
    const without_maxid = {
        compare: [
            { key: '/vitastor/config/inode/1/11', target: 'VERSION', version: 0 },
            { key: '/vitastor/index/image/sneak2', target: 'VERSION', version: 0 },
        ],
        success: [
            put('/vitastor/config/inode/1/11', JSON.stringify({ name: 'sneak2', owner: 'bob', size: 1024 })),
            put('/vitastor/index/image/sneak2', JSON.stringify({ id: 11, pool_id: 1 })),
        ],
    };
    assert.strictEqual(filter.filter_txn(BOB, without_maxid), null,
        'non-creator should not bypass creator_group by omitting maxid');
    const wrong_version = {
        compare: [
            { key: '/vitastor/index/maxid/1', target: 'VERSION', version: 2 },
        ],
        success: [],
    };
    assert.strictEqual(filter.filter_txn(ALICE, wrong_version), null,
        'maxid compare should require VERSION 0 or MOD');
    const wrong_maxid_put = {
        compare: [
            { key: '/vitastor/index/maxid/1', target: 'MOD', mod_revision: '7' },
        ],
        success: [
            put('/vitastor/index/maxid/1', '8'),
        ],
    };
    assert.strictEqual(filter.filter_txn(ALICE, wrong_maxid_put), null,
        'maxid write should only increment by one from the checked value');
}

// Admin wildcard /index/ permissions and client read-only maxid access stay unchanged
function test_unchanged_roles()
{
    const filter = make_filter();
    const admin_txn = {
        success: [
            put('/vitastor/index/maxid/1', '99'),
            put('/vitastor/index/image/any', JSON.stringify({ id: 99, pool_id: 1 })),
        ],
    };
    assert(filter.filter_txn(ADMIN, admin_txn), 'admin /index/ wildcard should still allow writes');
    const alice = filter._get_user(ALICE);
    assert(filter._check_read({ key: '/vitastor/index/maxid/1', value: '5' }, alice),
        'regular clients should still be able to read maxid');
}

function test_monitor_legacy_pgs()
{
    const filter = new VitastorAuthFilter({ cfg: {} });
    const mon = { user_type: 'mon' };
    const put_txn = (key) => ({
        compare: [],
        success: [ { request_put: { key, value: '{}' } } ],
    });
    assert.notEqual(filter.filter_txn(mon, put_txn('/vitastor/pg/config')), null);
    assert.notEqual(filter.filter_txn(mon, put_txn('/vitastor/config/pgs')), null);
    // Other /config/ keys remain read-only for the monitor role
    assert.equal(filter.filter_txn(mon, put_txn('/vitastor/config/pools')), null);
}

// Embedded Antietcd must pass etcd_prefix to the Vitastor auth filter
async function test_antietcd_prefix()
{
    const Module = require('module');
    const orig_load = Module._load;
    let last_cfg = null, last_antietcd = null;
    Module._load = function(request)
    {
        if (request === 'antietcd')
        {
            return class
            {
                constructor(cfg)
                {
                    this.cfg = cfg;
                    last_cfg = cfg;
                    last_antietcd = this;
                    // Match antietcd: the auth filter is constructed with the
                    // AntiEtcd instance and reads its configuration from .cfg
                    if (cfg.auth_filter)
                        this.auth_filter = new cfg.auth_filter(this);
                }

                async start() {}
            };
        }
        return orig_load.apply(this, arguments);
    };
    try
    {
        const AntiEtcdAdapter = require('./antietcd_adapter.js');
        await AntiEtcdAdapter.start_antietcd({
            use_antietcd: true,
            use_perms: true,
            etcd_address: 'http://127.0.0.1:2379',
            etcd_prefix: '/custom',
        });
        assert(last_cfg && last_antietcd && last_antietcd.auth_filter);
        assert.strictEqual(last_cfg.vitastor_prefix, '/custom');
        assert.strictEqual(last_cfg.cluster_key, '/custom');
        const filter = last_antietcd.auth_filter;
        assert.strictEqual(filter.prefix, '/custom');
        const txn = filter.filter_txn({ user_type: 'mon' }, {
            compare: [],
            success: [ { request_put: { key: '/custom/pg/config', value: '{}' } } ],
        });
        assert.notStrictEqual(txn, null);

        // Un-normalized prefixes must match the monitor's normalization
        last_cfg = null;
        last_antietcd = null;
        await AntiEtcdAdapter.start_antietcd({
            use_antietcd: true,
            use_perms: true,
            etcd_address: 'http://127.0.0.1:2379',
            etcd_prefix: 'custom/',
        });
        assert(last_cfg && last_antietcd && last_antietcd.auth_filter);
        assert.strictEqual(last_cfg.vitastor_prefix, '/custom');
        assert.strictEqual(last_cfg.cluster_key, '/custom');
        assert.strictEqual(last_antietcd.auth_filter.prefix, '/custom');

        // The default prefix still works when etcd_prefix is not configured
        last_cfg = null;
        last_antietcd = null;
        await AntiEtcdAdapter.start_antietcd({
            use_antietcd: true,
            use_perms: true,
            etcd_address: 'http://127.0.0.1:2379',
        });
        assert(last_cfg && last_antietcd && last_antietcd.auth_filter);
        assert.strictEqual(last_cfg.vitastor_prefix, '/vitastor');
        assert.strictEqual(last_antietcd.auth_filter.prefix, '/vitastor');
    }
    finally
    {
        Module._load = orig_load;
    }
}

function make_user_filter(user_value)
{
    const kvs = [];
    if (user_value !== undefined)
    {
        kvs.push([ '/vitastor/config/user/tenant', JSON.stringify(user_value) ]);
    }
    return new VitastorAuthFilter({ cfg: { vitastor_prefix: '/vitastor' }, etctree: { state: make_state(kvs) } });
}

// Missing CN and malformed user records must be denied cleanly without throwing
function test_missing_cn_and_malformed_user()
{
    let filter = make_user_filter();
    let context = { username: undefined };
    assert.strictEqual(filter._get_user(context), null);
    assert.strictEqual(filter.filter_txn(context, {
        success: [ { request_put: { key: Buffer.from('/vitastor/config/pools') } } ],
    }), null);
    let res = { responses: [ { response_range: { kvs: [ { key: Buffer.from('/vitastor/config/pools') } ] } } ] };
    filter.filter_txn_response(context, {}, res);
    assert.deepStrictEqual(res.responses[0].response_range.kvs, []);
    let msg = { result: { events: [ { kv: { key: Buffer.from('/vitastor/config/pools') } } ] } };
    filter.filter_watch_message(context, msg);
    assert.deepStrictEqual(msg.result.events, []);
    assert.strictEqual(filter.filter_api(context, 'maintenance_status'), false);

    // Non-object and array user records still yield complete userInfo with invalid perms
    for (const value of [ 'bad', 42, [], null ])
    {
        filter = make_user_filter(value);
        context = { username: 'tenant' };
        const userInfo = filter._get_user(context);
        assert.strictEqual(userInfo.name, 'tenant');
        assert.ok(userInfo.perms && userInfo.perms.keys && userInfo.perms.prefixes);
        assert.strictEqual(filter.filter_txn(context, {
            success: [ { request_put: { key: Buffer.from('/vitastor/x') } } ],
        }), null);
        res = { responses: [ { response_range: { kvs: [ { key: Buffer.from('/vitastor/config/pools') } ] } } ] };
        filter.filter_txn_response(context, {}, res);
        assert.deepStrictEqual(res.responses[0].response_range.kvs, []);
    }

    // Malformed index/image JSON (for example 'null') must not crash read filtering
    filter = make_user_filter({ type: 'client', groups: [] });
    context = { username: 'tenant' };
    assert.strictEqual(filter._check_read({
        key: '/vitastor/index/image/x',
        value: 'null',
    }, filter._get_user(context)), false);
}

async function run()
{
    test_allow_maxid_create();
    test_allow_missing_maxid();
    test_stale_maxid_cas();
    test_deny_non_creator();
    test_unchanged_roles();
    test_monitor_legacy_pgs();
    await test_antietcd_prefix();
    test_missing_cn_and_malformed_user();
    console.log('OK');
}

run().catch(e =>
{
    console.error(e);
    process.exit(1);
});
