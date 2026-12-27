// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

const assert = require('assert');
const http = require('http');
const Mon = require('./mon.js');
const EtcdAdapter = require('./etcd_adapter.js');

const sleep = ms => new Promise(ok => setTimeout(ok, ms));

async function run()
{
    let chunks;
    const etcd = http.createServer(async (req, res) =>
    {
        req.resume();
        res.writeHead(200, { 'Content-Length': 5, 'Connection': 'close' });
        for (const chunk of chunks)
        {
            res.write(chunk);
            await sleep(120);
        }
    });
    await new Promise(ok => etcd.listen(0, '127.0.0.1', ok));

    const mon = new Mon({ etcd_address: [ 'http://127.0.0.1:'+etcd.address().port ], config_path: __filename+'.missing' });
    mon.etcd = new EtcdAdapter(mon);
    await mon.etcd.parse_config(mon.config, true);
    chunks = [ '[', '1', ',', '2', ']' ];
    assert.deepEqual(await mon.etcd.etcd_call('/kv/range', {}, 200, 1), [ 1, 2 ], 'a slow reply must not be dropped');
    chunks = [ '[', '1' ];
    const result = await Promise.race([ mon.etcd.etcd_call('/kv/range', {}, 200, 1).catch(e => e), sleep(2000) ]);
    assert(result instanceof Error, 'a reply which stops in the middle must end with an error');
    console.log('OK');
    process.exit(0);
}

run().catch(e => { console.error(e); process.exit(1); });
