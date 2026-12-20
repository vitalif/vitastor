// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

// updating_total_stats must stay set until the async update completes, so a
// second stats event doesn't start a concurrent transaction.
// Run: node mon/test-update-stats-guard.js

const assert = require('assert');
const Mon = require('./mon.js');

const mon = new Mon({ config_path: '/nonexistent/vitastor.conf' });
const real_set_timeout = global.setTimeout;
let timers = [];
global.setTimeout = (fn, ms) =>
{
    const timer = { fn, ms, cleared: false };
    timers.push(timer);
    return timer;
};

let resolve_update = null;
let update_calls = 0;
mon.update_total_stats = () =>
{
    update_calls++;
    return new Promise((resolve) =>
    {
        resolve_update = resolve;
    });
};

(async () =>
{
    mon.schedule_update_stats();
    assert.equal(timers.length, 1);
    assert.equal(timers[0].ms, mon.config.mon_stats_timeout);
    timers.shift().fn();
    assert.equal(update_calls, 1);
    assert.equal(mon.updating_total_stats, true);

    // A new event while the update is pending only arms another timer; its
    // callback must not start an overlapping update
    mon.schedule_update_stats();
    assert.equal(timers.length, 1);
    timers.shift().fn();
    assert.equal(update_calls, 1);
    assert.equal(mon.updating_total_stats, true);
    assert.equal(timers.length, 1);

    resolve_update();
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(mon.updating_total_stats, false);

    // The rescheduled timer now starts the next update normally
    timers.shift().fn();
    assert.equal(update_calls, 2);
    assert.equal(mon.updating_total_stats, true);
    resolve_update();
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(mon.updating_total_stats, false);

    console.log('OK');
})().catch((err) =>
{
    console.error(err);
    process.exit(1);
}).finally(() =>
{
    global.setTimeout = real_set_timeout;
});
