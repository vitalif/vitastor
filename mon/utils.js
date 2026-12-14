// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

const os = require('os');

function local_ips(all)
{
    const ips = [];
    const ifaces = os.networkInterfaces();
    for (const ifname in ifaces)
    {
        for (const iface of ifaces[ifname])
        {
            if (iface.family == 'IPv4' && !iface.internal || all)
            {
                ips.push(iface.address);
            }
        }
    }
    return ips;
}

function b64(str)
{
    return Buffer.from(str).toString('base64');
}

function de64(str)
{
    return Buffer.from(str, 'base64').toString();
}

// Wait until the monitor becomes the master: create <etcd_prefix>/mon/master
// bound to the lease of the monitor if the key does not exist, otherwise retry.
// etcd_call is the etcd_call() of the adapter used to talk to etcd
async function elect_master(mon, etcd_call)
{
    const key = b64(mon.config.etcd_prefix+'/mon/master');
    const state = { ...mon.get_mon_state(), id: ''+mon.etcd_lease_id };
    console.log('Waiting to become master');
    // eslint-disable-next-line no-constant-condition
    while (1)
    {
        const res = await etcd_call('/kv/txn', {
            compare: [ { target: 'CREATE', create_revision: 0, key: key } ],
            success: [ { requestPut: { key: key, value: b64(JSON.stringify(state)), lease: ''+mon.etcd_lease_id } } ],
        }, mon.config.etcd_start_timeout, 0);
        if (res.succeeded)
        {
            break;
        }
        await new Promise(ok => setTimeout(ok, mon.config.etcd_start_timeout));
    }
    console.log('Became master');
}

module.exports = {
    b64,
    de64,
    elect_master,
    local_ips,
};
