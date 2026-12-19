// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

#undef NDEBUG
#include <assert.h>
#include "etcd_state_client_mock.h"
#include "str_util.h"
#include "ringloop.h"

etcd_mock_t::etcd_mock_t()
{
    timespec tv;
    clock_gettime(CLOCK_REALTIME, &tv);
    srand48(tv.tv_sec*1000000000 + tv.tv_nsec);
}

void etcd_mock_t::register_client(etcd_state_client_mock_t *client)
{
    clients.push_back(client);
}

void etcd_mock_t::unregister_client(etcd_state_client_mock_t *client)
{
    for (size_t i = 0; i < clients.size(); i++)
    {
        if (clients[i] == client)
        {
            clients.erase(clients.begin() + i);
            break;
        }
    }
}

void etcd_mock_t::notify(std::map<std::string, etcd_kv_t> & changes)
{
    if (ringloop)
    {
        // Copy: the caller's map may be gone by the time the ringloop gets here
        ringloop->set_immediate([this, changes]() mutable { notify_now(changes); });
    }
    else
        notify_now(changes);
}

void etcd_mock_t::notify_now(std::map<std::string, etcd_kv_t> & changes)
{
    auto clients_copy = clients;
    for (auto & client: clients_copy)
    {
        client->mock_apply_changes(changes);
    }
}

void etcd_mock_t::deliver(std::function<void(std::string, json11::Json)> cb, std::string err, json11::Json res)
{
    if (ringloop)
    {
        ringloop->set_immediate([cb, err, res]() { cb(err, res); });
    }
    else
        cb(err, res);
}

void etcd_mock_t::set(const std::string& key, const std::string& value, uint64_t mod_revision, uint64_t lease_id)
{
    if (!mod_revision)
        mod_revision = ++this->mod_revision;
    this->data[key] = (etcd_mock_key_data_t){ .value = value, .mod_revision = mod_revision, .lease_id = lease_id };
    std::string err;
    json11::Json json_value = json11::Json::parse(value, err);
    if (err != "")
    {
        fprintf(stderr, "Invalid JSON in etcd key %s during test: %s\n", key.c_str(), value.c_str());
        exit(1);
    }
    std::map<std::string, etcd_kv_t> changes;
    changes[key] = { .key = key, .value = json_value, .mod_revision = mod_revision };
    notify(changes);
}

void etcd_mock_t::etcd_call(const std::string & api, json11::Json payload, std::function<void(std::string, json11::Json)> callback, etcd_state_client_mock_t *from)
{
    printf("+ etcd: %s\n", api.c_str());
    if (api == "/kv/txn")
    {
        bool ok = true;
        for (auto& check: payload["compare"].array_items())
        {
            auto key = base64_decode(check["key"].string_value());
            etcd_mock_key_data_t *key_data = data.find(key) != data.end() ? &data.at(key) : NULL;
            auto target = check["target"].string_value();
            auto res = check["result"].string_value();
            assert(res == "LESS" || res == "");
            bool less = res == "LESS";
            if (target == "MOD")
            {
                uint64_t rev = check["mod_revision"].uint64_value();
                assert(!less || rev);
                ok = ok && (less ? (!key_data || key_data->mod_revision < rev) : (key_data && key_data->mod_revision == rev));
            }
            else if (target == "CREATE")
            {
                uint64_t rev = check["create_revision"].uint64_value();
                assert(rev == 0 && !less);
                ok = ok && !key_data;
            }
            else if (target == "VERSION")
            {
                uint64_t rev = check["version"].uint64_value();
                assert(rev == 0 && !less);
                ok = ok && !key_data;
            }
            else if (target == "LEASE")
            {
                assert(!less);
                uint64_t lease_id = check["lease"].uint64_value();
                ok = ok && key_data && key_data->lease_id == lease_id;
            }
            else
                assert(0);
        }
        std::map<std::string, etcd_kv_t> changes;
        bool has_mod = false;
        for (auto& op: payload[ok ? "success" : "failure"].array_items())
        {
            auto& obj = op.object_items();
            has_mod = has_mod || obj.find("request_put") != obj.end() ||
                obj.find("request_delete_range") != obj.end();
        }
        if (has_mod)
        {
            mod_revision++;
        }
        json11::Json::array responses;
        for (auto& op_ptr: payload[ok ? "success" : "failure"].array_items())
        {
            auto& op = op_ptr.object_items();
            if (op.find("request_range") != op.end())
            {
                json11::Json::array kvs;
                auto req = op.at("request_range");
                auto key = base64_decode(req["key"].string_value());
                auto range_end = base64_decode(req["range_end"].string_value());
                auto begin_it = range_end.empty() ? data.find(key) : data.lower_bound(key);
                auto end_it = range_end.empty() ? (begin_it == data.end() ? begin_it : std::next(begin_it)) : data.lower_bound(range_end);
                for (auto it = begin_it; it != end_it; it++)
                {
                    printf("\\- get: %s = %s, rev %ju\n", it->first.c_str(), it->second.value.c_str(), it->second.mod_revision);
                    kvs.push_back(json11::Json::object {
                        { "key", base64_encode(it->first) },
                        { "value", base64_encode(it->second.value) },
                        { "mod_revision", it->second.mod_revision },
                    });
                }
                responses.push_back(json11::Json::object {
                    { "response_range", json11::Json::object{ { "header", json11::Json::object{ { "revision", mod_revision } } }, { "kvs", kvs } } },
                });
            }
            else if (op.find("request_put") != op.end())
            {
                auto req = op.at("request_put");
                auto key = base64_decode(req["key"].string_value());
                auto value = base64_decode(req["value"].string_value());
                auto lease_id = req["lease"].uint64_value();
                printf("\\- put: %s = %s, rev %ju, lease %ju\n", key.c_str(), value.c_str(), mod_revision, lease_id);
                data[key] = {
                    .value = value,
                    .mod_revision = mod_revision,
                    .lease_id = lease_id,
                };
                std::string err;
                json11::Json json_value = json11::Json::parse(value, err);
                if (err != "")
                {
                    fprintf(stderr, "Invalid JSON in etcd key %s during test: %s\n", key.c_str(), value.c_str());
                    exit(1);
                }
                changes[key] = { .key = key, .value = json_value, .mod_revision = mod_revision };
                responses.push_back(json11::Json::object {
                    { "response_put", json11::Json::object{ { "header", json11::Json::object{ { "revision", mod_revision } } } } },
                });
            }
            else if (op.find("request_delete_range") != op.end())
            {
                auto req = op.at("request_delete_range");
                auto key = base64_decode(req["key"].string_value());
                auto range_end = base64_decode(req["range_end"].string_value());
                uint64_t n_del = 0;
                auto begin_it = range_end.empty() ? data.find(key) : data.lower_bound(key);
                auto end_it = range_end.empty()
                    ? (begin_it == data.end() ? begin_it : std::next(begin_it))
                    : data.lower_bound(range_end);
                for (auto it = begin_it; it != end_it; )
                {
                    auto del_key = it->first;
                    printf("\\- del: %s\n", del_key.c_str());
                    changes[del_key] = { .key = del_key, .mod_revision = mod_revision };
                    n_del++;
                    data.erase(it++);
                }
                responses.push_back(json11::Json::object {
                    { "response_delete_range", json11::Json::object{ { "header", json11::Json::object{ { "revision", mod_revision } } }, { "deleted", n_del } } },
                });
            }
        }
        deliver(callback, "", json11::Json::object{
            { "header", json11::Json::object{ { "revision", mod_revision } } },
            { "succeeded", ok },
            { "responses", responses }
        });
        // Deliver changes to the other clients' views, like an etcd watch
        if (changes.size())
            notify(changes);
    }
    else if (api == "/kv/lease/revoke")
    {
        // An OSD going down takes its keys with it, like in real etcd
        uint64_t lease_id = strtoull(payload["ID"].string_value().c_str(), NULL, 10);
        for (auto it = data.begin(); it != data.end(); )
        {
            if (it->second.lease_id == lease_id)
                data.erase(it++);
            else
                it++;
        }
        leases.erase(lease_id);
        deliver(callback, "", json11::Json::object{
            { "header", json11::Json::object{ { "revision", mod_revision } } }
        });
    }
    else if (api == "/lease/grant")
    {
        uint64_t lease_id = (((uint64_t)lrand48()) << 32) | lrand48();
        leases[lease_id] = payload["TTL"].uint64_value();
        deliver(callback, "", json11::Json::object{ { "ID", std::to_string(lease_id) } });
    }
    else if (api == "/lease/keepalive")
    {
        // A lease never expires in the mock; a TTL of 0 would kill the OSD
        uint64_t lease_id = payload["ID"].uint64_value();
        std::string lid = payload["ID"].string_value();
        if (lid != "")
            lease_id = strtoull(lid.c_str(), NULL, 10);
        uint64_t ttl = leases.find(lease_id) != leases.end() ? leases[lease_id] : 0;
        deliver(callback, "", json11::Json::object{ { "result", json11::Json::object{ { "TTL", (double)ttl } } } });
    }
    else
        deliver(callback, "Unsupported", json11::Json());
}

etcd_state_client_mock_t::etcd_state_client_mock_t(etcd_mock_t & store)
{
    this->store = &store;
    store.register_client(this);
}

etcd_state_client_mock_t::~etcd_state_client_mock_t()
{
    store->unregister_client(this);
}

void etcd_state_client_mock_t::etcd_add_watch(json11::Json watch)
{
}

std::string etcd_state_client_mock_t::get_username()
{
    return username;
}

void etcd_state_client_mock_t::etcd_call_oneshot(const std::string & etcd_address, const std::string & api, json11::Json payload,
    int timeout, std::function<void(std::string, json11::Json)> callback)
{
}

void etcd_state_client_mock_t::pause()
{
    paused = true;
}

void etcd_state_client_mock_t::resume(size_t n)
{
    std::vector<etcd_mock_request_t> ran;
    if (!n)
    {
        paused = false;
        ran = std::move(queue);
    }
    else if (n >= queue.size())
        ran = std::move(queue);
    else
    {
        for (size_t i = 0; i < n; i++)
            ran.push_back(std::move(queue[i]));
        queue.erase(queue.begin(), queue.begin() + n);
    }
    for (auto& req: ran)
    {
        etcd_call_nopause(req.api, req.payload, req.timeout, req.retries, req.interval, req.callback);
    }
}

void etcd_state_client_mock_t::set(const std::string& key, json11::Json data, uint64_t mod_revision, uint64_t lease_id)
{
    store->set(key, data.dump(), mod_revision, lease_id);
}

void etcd_state_client_mock_t::etcd_call(const std::string & api, json11::Json payload, int timeout,
    int retries, int interval, std::function<void(std::string, json11::Json)> callback)
{
    if (paused)
    {
        queue.push_back({ api, payload, timeout, retries, interval, callback });
        return;
    }
    etcd_call_nopause(api, payload, timeout, retries, interval, callback);
}

void etcd_state_client_mock_t::etcd_call_nopause(std::string api, json11::Json payload, int timeout,
    int retries, int interval, std::function<void(std::string, json11::Json)> callback)
{
    store->etcd_call(api, payload, callback, this);
}

void etcd_state_client_mock_t::request_watch_progress()
{
    progress_requests++;
}

void etcd_state_client_mock_t::mock_progress()
{
    config_watch_lags = false;
    auto held = std::move(lagging_config_changes);
    lagging_config_changes.clear();
    etcd_watch_revision_config = etcd_watch_revision_osd = etcd_watch_revision_pg = store->mod_revision;
    mock_apply_changes(held);
    // A real client calls the hook for a message without events too
    if (held.empty() && on_change_hook != NULL)
        on_change_hook(held);
}

void etcd_state_client_mock_t::mock_apply_changes(std::map<std::string, etcd_kv_t> & all_changes)
{
    std::map<std::string, etcd_kv_t> changes;
    for (auto & kv: all_changes)
    {
        if (config_watch_lags && kv.first.substr(0, etcd_prefix.size()+8) == etcd_prefix+"/config/")
            lagging_config_changes[kv.first] = kv.second;
        else
            changes[kv.first] = kv.second;
    }
    for (auto & kv: changes)
    {
        parse_state(kv.second);
        // One message carries all watches here, as antietcd does
        if (!config_watch_lags && etcd_watch_revision_config < kv.second.mod_revision)
            etcd_watch_revision_config = kv.second.mod_revision;
    }
    // A real client can't react to any change before its load finished: the
    // watch starts after the range read. Stash changes until then, otherwise
    // the OSD applies half-loaded configs (PGs start with epoch 0 and write a
    // reset epoch back into etcd, clobbering the real one)
    for (auto & kv: changes)
        pending_changes[kv.first] = kv.second;
    if (!pgs_loaded)
        return;
    auto pending = std::move(pending_changes);
    pending_changes.clear();
    if (pending.size() && on_change_hook != NULL)
        on_change_hook(pending);
}

void etcd_state_client_mock_t::load_global_config()
{
    etcd_state_client_t::load_global_config([this](const std::string & err) {});
}

void etcd_state_client_mock_t::load_pgs()
{
    etcd_state_client_t::load_pgs([this](const std::string & err)
    {
        pgs_loaded = true;
        // The range read already contains everything up to the load revision;
        // replay only the newer changes, like a watch would from that revision
        auto pending = std::move(pending_changes);
        pending_changes.clear();
        std::map<std::string, etcd_kv_t> fresh;
        for (auto & kv: pending)
            if (kv.second.mod_revision >= etcd_watch_revision_pg)
                fresh[kv.first] = kv.second;
        if (fresh.size() && on_change_hook != NULL)
            on_change_hook(fresh);
    });
}
