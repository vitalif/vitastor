// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

const assert = require('assert');
const net = require('net');
const WebSocket = require('ws');
const Mon = require('./mon.js');
const EtcdAdapter = require('./etcd_adapter.js');

async function run()
{
    const etcd = new WebSocket.Server({ port: 0, host: '127.0.0.1' });
    await new Promise(ok => etcd.on('listening', ok));
    const unused = net.createServer();
    await new Promise(ok => unused.listen(0, '127.0.0.1', ok));
    const refused_port = unused.address().port;
    await new Promise(ok => unused.close(ok));

    const mon = new Mon({
        etcd_address: [ 'http://127.0.0.1:'+refused_port, 'http://127.0.0.1:'+etcd.address().port ],
        etcd_mon_timeout: 200,
        config_path: __filename+'.missing',
    });
    mon.etcd = new EtcdAdapter(mon);
    mon.on_die = () => assert.fail('the monitor must not restart');
    await mon.etcd.parse_config(mon.config, true);
    const is_refused = url => url.includes(':'+refused_port);
    const urls = [ ...mon.etcd.etcd_local, ...mon.etcd.etcd_urls ];
    mon.etcd.selected_etcd_url = urls.find(is_refused);
    mon.etcd.etcd_urls_to_try = urls.filter(url => !is_refused(url));
    mon.etcd_watch_revision = BigInt(1);
    await mon.etcd.start_watcher(2);

    const ws = mon.etcd.ws;
    assert.equal(ws.readyState, WebSocket.OPEN);
    await new Promise(ok => setTimeout(ok, 500));
    assert(mon.etcd.ws === ws && ws.readyState == WebSocket.OPEN,
        'the timer of a refused connection must not close the next one');
    console.log('OK');
    process.exit(0);
}

run().catch(e => { console.error(e); process.exit(1); });
