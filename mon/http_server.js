// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

const fsp = require('fs').promises;
const http = require('http');
const https = require('https');

async function create_http_server(cfg, handler)
{
    let server;
    if (cfg.mon_https_cert)
    {
        const tls = {
            key: await fsp.readFile(cfg.mon_https_key),
            cert: await fsp.readFile(cfg.mon_https_cert),
        };
        if (cfg.mon_https_ca)
        {
            tls.ca = await fsp.readFile(cfg.mon_https_ca);
        }
        if (cfg.mon_https_client_auth)
        {
            tls.requestCert = true;
        }
        server = https.createServer(tls, handler);
    }
    else
    {
        server = http.createServer(handler);
    }
    try
    {
        await new Promise((resolve, reject) =>
        {
            const on_error = (e) =>
            {
                server.removeListener('listening', on_listening);
                reject(e);
            };
            const on_listening = () =>
            {
                resolve();
            };
            server.once('error', on_error);
            server.once('listening', on_listening);
            server.listen(cfg.mon_http_port || 8060, cfg.mon_http_ip || undefined);
        });
    }
    catch (e)
    {
        console.error(
            'HTTP server disabled because listen at address: '+
            (cfg.mon_http_ip || '')+':'+(cfg.mon_http_port || 8060)+' failed with error: '+e
        );
        return null;
    }
    return server;
}

module.exports = { create_http_server };
