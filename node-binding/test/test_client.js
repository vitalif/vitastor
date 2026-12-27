// Common Vitastor node-binding tests.
// Usage: node node-binding/test/test_client.js [path-to-built-node-binding]

'use strict';

const fs = require('fs');
const path = require('path');
const vitastor = require(process.argv[2] || path.join(__dirname, '..'));

let failed = 0;
function expectThrow(label, fn, msg)
{
    try
    {
        fn();
        console.log('FAIL (no throw): ' + label);
        failed++;
    }
    catch (e)
    {
        if (msg && e.message !== msg)
        {
            console.log('FAIL (wrong error): ' + label + ' -> ' + e.message);
            failed++;
        }
        else
        {
            console.log('ok: ' + label);
        }
    }
}
function expectNoThrow(label, fn)
{
    try
    {
        fn();
        console.log('ok: ' + label);
    }
    catch (e)
    {
        console.log('FAIL (threw): ' + label + ' -> ' + e.message);
        failed++;
    }
}
function finish()
{
    if (failed)
        console.log('FAILED: ' + failed);
    process.exit(failed ? 1 : 0);
}

// Missing/invalid arguments must throw JS exceptions instead of dereferencing
// undefined values or aborting the Node process.
function test_missing_args()
{
    expectThrow('new Client()', () => new vitastor.Client());
    expectThrow('new Client(undefined)', () => new vitastor.Client(undefined));
    expectThrow('new Image()', () => new vitastor.Image());
    expectThrow('new KV()', () => new vitastor.KV());
    expectThrow('new KVListing()', () => new vitastor.KVListing());

    const client = new vitastor.Client({ client_exit_on_error: '0', etcd_address: '127.0.0.1:1' });

    expectThrow('new Image(client)', () => new vitastor.Image(client));
    expectThrow('client.read missing callback', () => client.read(1, 1, 0, 4096));
    expectThrow('client.read undefined callback', () => client.read(1, 1, 0, 4096, undefined));
    expectThrow('client.write missing callback', () => client.write(1, 1, 0, Buffer.from('x')));
    expectThrow('client.write undefined callback', () => client.write(1, 1, 0, Buffer.from('x'), undefined));
    expectThrow('client.write non-Buffer arg', () => client.write(1, 1, 0, 'x', () => {}));
    expectThrow('client.write non-Buffer array element', () => client.write(1, 1, 0, [Buffer.alloc(1), 'x'], () => {}));
    expectThrow('client.delete missing callback', () => client.delete(1, 1, 0, 4096));
    expectThrow('client.sync missing callback', () => client.sync());
    expectThrow('client.read_bitmap missing callback', () => client.read_bitmap(1, 1, 0, 4096, true));
    expectThrow('client.on_ready missing callback', () => client.on_ready());
    expectThrow('client.get_min_io_size missing arg', () => client.get_min_io_size());
    expectThrow('client.get_max_atomic_write_size missing arg', () => client.get_max_atomic_write_size());
    expectThrow('client.get_immediate_commit missing arg', () => client.get_immediate_commit());

    const image = new vitastor.Image(client, 'test-image');
    expectThrow('image.read missing callback', () => image.read(0, 4096));
    expectThrow('image.read undefined callback', () => image.read(0, 4096, undefined));
    expectThrow('image.write missing callback', () => image.write(0, Buffer.from('x')));
    expectThrow('image.sync missing callback', () => image.sync());
    expectThrow('image.read_bitmap missing callback', () => image.read_bitmap(0, 4096, true));
    expectThrow('image.get_info missing callback', () => image.get_info());

    const kv = new vitastor.KV(client);
    expectThrow('kv.open missing callback', () => kv.open(1, 1, {}));
    expectThrow('kv.close missing callback', () => kv.close());
    expectThrow('kv.set_config missing arg', () => kv.set_config());
    expectThrow('kv.get missing callback', () => kv.get('key'));
    expectThrow('kv.get_cached missing callback', () => kv.get_cached('key'));
    expectThrow('kv.set missing callback', () => kv.set('key', 'value'));
    expectThrow('kv.del missing callback', () => kv.del('key'));

    const listing = kv.list();
    expectThrow('listing.next undefined callback', () => listing.next(undefined));
    listing.close();
}

// A Buffer[] write must keep each element Buffer alive after the caller
// mutates/clears the JS array while I/O is in flight.
function test_buffer_array_gc(done)
{
    if (!global.gc)
    {
        console.error('Run with node --expose-gc');
        process.exit(2);
    }

    const c = new vitastor.Client({ client_exit_on_error: '0', etcd_address: '127.0.0.1:1' });

    function startArrayWrite()
    {
        let bufs = [Buffer.allocUnsafeSlow(4096), Buffer.allocUnsafeSlow(4096)];
        bufs[0].fill(0x41);
        bufs[1].fill(0x42);
        const ref = new WeakRef(bufs[0]);
        c.write(1, 1, 0, bufs, () => {});
        // Clear both the elements and the array: only the addon can keep the buffers alive
        bufs[0] = null;
        bufs[1] = null;
        bufs.length = 0;
        bufs = null;
        return ref;
    }

    function startImageArrayWrite()
    {
        let bufs = [Buffer.allocUnsafeSlow(4096)];
        bufs[0].fill(0x43);
        const ref = new WeakRef(bufs[0]);
        const img = new vitastor.Image(c, 'test');
        img.write(0, bufs, () => {});
        bufs.length = 0;
        bufs = null;
        return ref;
    }

    const refs = [startArrayWrite(), startImageArrayWrite()];

    setImmediate(() =>
    {
        global.gc();
        global.gc();
        const labels = ['client.write(Buffer[])', 'image.write(Buffer[])'];
        for (let i = 0; i < refs.length; i++)
        {
            if (refs[i].deref() === undefined)
            {
                console.log('FAIL: ' + labels[i] + ' element Buffer was collected while I/O was in flight');
                failed++;
            }
            else
            {
                console.log('ok: ' + labels[i] + ' retained element Buffer');
            }
        }
        done();
    });
}

test_missing_args();
test_buffer_array_gc(finish);
