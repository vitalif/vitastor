// Regression test: create_http_server() must report EADDRINUSE by returning
// null instead of silently swallowing the asynchronous listen() error.
// Usage: node mon/test-http-server-listen.js

const http = require('http');
const { create_http_server } = require('./http_server.js');

async function main()
{
    const holder = http.createServer((req, res) => res.end('holder'));
    await new Promise((resolve, reject) =>
    {
        holder.once('error', reject);
        holder.listen(0, '127.0.0.1', resolve);
    });
    const busy_port = holder.address().port;
    const server = await create_http_server({ mon_http_port: busy_port, mon_http_ip: '127.0.0.1' }, (req, res) => res.end('ok'));
    if (server !== null)
    {
        console.log('FAIL: create_http_server returned a server for a busy port');
        if (server)
            server.close();
        holder.close();
        process.exit(1);
    }
    await new Promise(resolve => holder.close(resolve));

    const free_port = busy_port;
    const ok_server = await create_http_server({ mon_http_port: free_port, mon_http_ip: '127.0.0.1' }, (req, res) => res.end('ok'));
    if (!ok_server || !ok_server.listening)
    {
        console.log('FAIL: create_http_server did not listen on a free port');
        process.exit(1);
    }
    await new Promise(resolve => ok_server.close(resolve));
    console.log('test-http-server-listen: OK');
}

main().catch(e =>
{
    console.error(e);
    process.exit(1);
});
