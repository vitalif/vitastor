// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// make-etcd --copy-to-osd-node must copy the admin certificates referenced by
// vitastor.conf when use_perms is enabled.
// Run: node mon/test-make-etcd.js

const assert = require('assert');
const child_process = require('child_process');
const fs = require('fs');
const os = require('os');
const path = require('path');

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'make-etcd-osd-'));
try
{
    const bin = path.join(tmp, 'bin');
    const conf = path.join(tmp, 'conf');
    fs.mkdirSync(bin);
    fs.mkdirSync(conf);
    const args_file = path.join(tmp, 'scp.args');
    const scp = path.join(bin, 'scp');
    fs.writeFileSync(scp, '#!/bin/sh\necho "$@" >> "'+args_file+'"\n');
    fs.chmodSync(scp, 0o755);
    const config_path = path.join(conf, 'vitastor.conf');
    fs.writeFileSync(config_path, JSON.stringify({
        etcd_address: [ 'https://127.0.0.1:2379' ],
        use_perms: true,
    }));
    child_process.execFileSync(process.execPath, [
        path.join(__dirname, 'scripts', 'make-etcd'),
        '--copy-to-osd-node', 'osd-node1,osd-node2', config_path,
    ], { env: { ...process.env, PATH: bin+':'+process.env.PATH } });
    const lines = fs.readFileSync(args_file, 'utf-8').trim().split('\n').filter(s => s);
    assert.strictEqual(lines.length, 2, 'expected two scp invocations, got '+lines.length);
    for (const [i, node] of [ 'osd-node1', 'osd-node2' ].entries())
    {
        const args = lines[i].trim().split(/\s+/);
        assert(args.includes('root@'+node+':/etc/vitastor/'), 'missing target '+node+': '+lines[i]);
        const copied = args.map(f => path.basename(f));
        for (const f of [ 'vitastor.conf', 'antietcd_ca.crt', 'osd.crt', 'osd.key', 'client_ca.crt', 'admin_ca.crt', 'admin.crt', 'admin.key' ])
        {
            assert(copied.includes(f), 'missing '+f+' in scp arguments for '+node+': '+lines[i]);
        }
    }
    console.log('OK');
}
finally
{
    fs.rmSync(tmp, { recursive: true, force: true });
}
