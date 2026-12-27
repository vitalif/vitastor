// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)


const assert = require('assert');
const Mon = require('./mon.js');
const { b64, de64 } = require('./utils.js');

const POOLS = '/vitastor/config/pools', HISTORY = '/vitastor/pg/history/1/';

async function delete_pool(pools_revision)
{
    const mon = new Mon({ config_path: __filename+'.missing' });
    mon.etcd_lease_id = '1';
    mon.etcd_watch_revision = BigInt(20);
    mon.state.config.pools = {};
    mon.state.pg.config = { items: { 1: { 1: { osd_set: [ 1, 2 ], primary: 1, pause: true } } } };
    let deleted = false;
    mon.etcd = { etcd_call: async (path, { compare, success }) =>
    {
        const succeeded = compare.every(({ key, target, result, mod_revision }) =>
            de64(key) != POOLS || target == 'MOD' && result == 'LESS' && pools_revision < Number(mod_revision));
        deleted = succeeded && success.some(({ requestDeleteRange: del }) => del && del.key == b64(HISTORY));
        return { succeeded };
    } };
    return { applied: await mon.apply_pool_pgs([], {}, {}, 'hash'), deleted };
}

async function run()
{
    assert.deepEqual(await delete_pool(19), { applied: true, deleted: true });
    assert.deepEqual(await delete_pool(20), { applied: false, deleted: false },
        'PG history must stay when the pool list has changed since the monitor read it');
    console.log('OK');
}

run().catch(e => { console.error(e); process.exit(1); });
