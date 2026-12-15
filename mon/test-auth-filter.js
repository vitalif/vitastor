// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

// Range deletes allowed to an OSD by the auth filter. Run: node mon/test-auth-filter.js

const assert = require('assert');
const VitastorAuthFilter = require('./vitastor_auth_filter.js');

const filter = new VitastorAuthFilter({ cfg: {} });
const osd = filter._get_user({ user_type: 'osd' });
const del = (key, range_end) => filter._check_req({ request_delete_range: { key, range_end } }, osd, {});

// A whole directory of a writable prefix, as mon.js deletes /pg/history/<pool>/
assert.equal(del('/vitastor/osd/state/', '/vitastor/osd/state0'), true);
assert.equal(del('/vitastor/pg/history/5/', '/vitastor/pg/history/50'), true);
// One writable key
assert.equal(del('/vitastor/osd/state/1'), true);
// No write access
assert.equal(del('/vitastor/config/', '/vitastor/config0'), false);
// Start key in /osd/, end of the range outside of it: would delete /pg/config and everything else up to "zzz"
assert.equal(del('/vitastor/osd/', '/vitastor/zzz0'), false);
assert.equal(del('/vitastor/osd/', '/vitastor/pg/0'), false);
// Start key outside of vitastor_prefix
assert.equal(del('/vitastox/osd/state/', '/vitastox/osd/state0'), false);
console.log('OK');
