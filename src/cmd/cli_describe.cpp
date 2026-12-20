// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "cli_fix.h"
#include "cluster_client.h"
#include "pg_states.h"
#include "str_util.h"

std::vector<uint64_t> parse_uint64_list(json11::Json val)
{
    std::vector<uint64_t> ret;
    if (val.is_number())
        ret.push_back(val.uint64_value());
    else if (val.is_string())
    {
        const std::string & s = val.string_value();
        for (int i = 0, p = -1; i <= s.size(); i++)
        {
            if (p < 0 && i < s.size() && (isdigit(s[i]) || s[i] == 'x'))
                p = i;
            else if (p >= 0 && (i >= s.size() || !isdigit(s[i]) && s[i] != 'x'))
            {
                ret.push_back(stoull_full(s.substr(p, i-p), 0));
                p = -1;
            }
        }
    }
    else if (val.is_array())
    {
        for (auto & pg_num: val.array_items())
            ret.push_back(pg_num.uint64_value());
    }
    return ret;
}

static uint64_t parse_uint64_option(const json11::Json & val)
{
    if (val.is_number())
        return val.uint64_value();
    // to support 0x...
    return stoull_full(val.string_value(), 0);
}

struct cli_describe_t
{
    uint64_t object_state = 0;
    pool_id_t only_pool = 0;
    pg_num_t only_pg = 0;
    std::vector<osd_num_t> only_osds;
    uint64_t min_inode = 0, max_inode = 0;
    uint64_t min_offset = 0, max_offset = 0;
    std::map<osd_num_t, std::string> skipped_pgs;
    bool incomplete = false;

    cli_tool_t *parent = NULL;
    int state = 0;
    int count = 0;

    json11::Json options;
    cli_result_t result;
    json11::Json::array describe_items;

    bool is_done()
    {
        return state == 100;
    }

    bool is_osd_up(osd_num_t osd_num)
    {
        auto & peer_states = parent->cli->st_cli->peer_states;
        auto peer_it = peer_states.find(osd_num);
        return peer_it != peer_states.end() && !peer_it->second.is_null();
    }

    void parse_options(json11::Json cfg)
    {
        uint64_t pool_id;
        std::string pool_name;
        if (!cfg["pool"].is_null())
        {
            pool_id = cfg["pool"].uint64_value();
            pool_name = pool_id ? "" : cfg["pool"].string_value();
        }
        else
        {
            pool_id = cfg["pool_id"].uint64_value();
            pool_name = pool_id ? "" : cfg["pool_name"].string_value();
        }
        only_pool = pool_id;
        if (!only_pool && pool_name != "")
        {
            for (auto & pp: parent->cli->st_cli->pool_config)
            {
                if (pp.second.name == pool_name)
                {
                    only_pool = pp.first;
                    break;
                }
            }
        }
        only_pg = cfg["pg"].uint64_value();
        min_inode = parse_uint64_option(cfg["inode"]);
        min_offset = parse_uint64_option(cfg["min_offset"]);
        max_offset = parse_uint64_option(cfg["max_offset"]);
        if (min_inode)
        {
            if (!INODE_POOL(min_inode))
                min_inode |= (uint64_t)only_pool << (64-POOL_ID_BITS);
            max_inode = min_inode;
        }
        else
        {
            min_inode = parse_uint64_option(cfg["min_inode"]);
            max_inode = parse_uint64_option(cfg["max_inode"]);
            if (!min_inode && !max_inode && only_pool)
            {
                min_inode = (uint64_t)only_pool << (64-POOL_ID_BITS);
                max_inode = ((uint64_t)only_pool << (64-POOL_ID_BITS)) |
                    (((uint64_t)1 << (64-POOL_ID_BITS)) - 1);
            }
        }
        // The OSD ends the listing at (max_inode, max_offset) inclusive
        if (max_inode && cfg["max_offset"].is_null())
            max_offset = UINT64_MAX;
        only_osds = parse_uint64_list(!cfg["osd"].is_null() ? cfg["osd"] : cfg["osds"]);
        object_state = stoull_full(cfg["object_state"].string_value(), 0);
        if (!object_state && cfg["object_state"].is_string())
        {
            if (cfg["object_state"].string_value().find("inconsistent") != std::string::npos)
                object_state |= OBJ_INCONSISTENT;
            if (cfg["object_state"].string_value().find("corrupted") != std::string::npos)
                object_state |= OBJ_CORRUPTED;
            if (cfg["object_state"].string_value().find("incomplete") != std::string::npos)
                object_state |= OBJ_INCOMPLETE;
            if (cfg["object_state"].string_value().find("degraded") != std::string::npos)
                object_state |= OBJ_DEGRADED;
            if (cfg["object_state"].string_value().find("misplaced") != std::string::npos)
                object_state |= OBJ_MISPLACED;
        }
        else if (!object_state && cfg["object_state"].is_array())
        {
            for (auto & st: cfg["object_state"].array_items())
            {
                if (st == "inconsistent")
                    object_state |= OBJ_INCONSISTENT;
                else if (st == "corrupted")
                    object_state |= OBJ_CORRUPTED;
                else if (st == "incomplete")
                    object_state |= OBJ_INCOMPLETE;
                else if (st == "degraded")
                    object_state |= OBJ_DEGRADED;
                else if (st == "misplaced")
                    object_state |= OBJ_MISPLACED;
            }
        }
    }

    void loop()
    {
        if (state == 1)
            goto resume_1;
        if (state == 100)
            return;
        parse_options(options);
        if (min_inode && !INODE_POOL(min_inode))
        {
            result = (cli_result_t){ .err = EINVAL, .text = "Pool is not specified" };
            state = 100;
            return;
        }
        if (!only_osds.size())
        {
            uint64_t min_pool = min_inode >> (64-POOL_ID_BITS);
            uint64_t max_pool = max_inode >> (64-POOL_ID_BITS);
            for (auto & pp: parent->cli->st_cli->pool_config)
            {
                if (pp.first >= min_pool && (!max_pool || pp.first <= max_pool))
                {
                    for (auto & pgp: pp.second.pg_config)
                    {
                        if (only_pool && only_pg && (pp.first != only_pool || pgp.first != only_pg))
                            continue;
                        if (is_osd_up(pgp.second.cur_primary))
                            only_osds.push_back(pgp.second.cur_primary);
                        else
                        {
                            auto & pgs = skipped_pgs[pgp.second.cur_primary];
                            pgs += (pgs == "" ? "" : ", ")+std::to_string(pp.first)+"/"+std::to_string(pgp.first);
                        }
                    }
                }
            }
        }
        else
        {
            std::vector<osd_num_t> filtered_osds;
            for (auto osd_num: only_osds)
            {
                if (is_osd_up(osd_num))
                    filtered_osds.push_back(osd_num);
                else
                    skipped_pgs[osd_num] = "";
            }
            only_osds = filtered_osds;
        }
        // Requests to an OSD which is down are never answered
        for (auto & sk: skipped_pgs)
        {
            if (!sk.first)
                fprintf(stderr, "No primary OSD for PG %s, skipping\n", sk.second.c_str());
            else if (sk.second != "")
                fprintf(stderr, "OSD %ju is down, skipping PG %s\n", sk.first, sk.second.c_str());
            else
                fprintf(stderr, "OSD %ju is down, skipping it\n", sk.first);
            incomplete = true;
        }
        remove_duplicates(only_osds);
        parent->cli->init_msgr();
        if (parent->json_output && parent->is_command_line)
        {
            printf("[\n");
        }
        for (int i = 0; i < only_osds.size(); i++)
        {
            osd_op_t *op = new osd_op_t;
            op->req = (osd_any_op_t){
                .describe = (osd_op_describe_t){
                    .header = (osd_op_header_t){
                        .magic = SECONDARY_OSD_OP_MAGIC,
                        .opcode = OSD_OP_DESCRIBE,
                    },
                    .object_state = object_state,
                    .min_inode = min_inode,
                    .min_offset = min_offset,
                    .max_inode = max_inode,
                    .max_offset = max_offset,
                    .pool_id = only_pool,
                    .pg_num = only_pg,
                },
            };
            op->callback = [this, osd_num = only_osds[i]](osd_op_t *op)
            {
                if (op->reply.hdr.retval < 0)
                {
                    incomplete = true;
                    fprintf(
                        stderr, "Failed to describe objects on OSD %ju (retval=%jd)\n",
                        osd_num, op->reply.hdr.retval
                    );
                }
                else if (op->reply.describe.result_bytes != op->reply.hdr.retval * sizeof(osd_reply_describe_item_t))
                {
                    incomplete = true;
                    fprintf(
                        stderr, "Invalid response size from OSD %ju (expected %ju bytes, got %ju bytes)\n",
                        osd_num, op->reply.hdr.retval * sizeof(osd_reply_describe_item_t), op->reply.describe.result_bytes
                    );
                }
                else
                {
                    osd_reply_describe_item_t *items = (osd_reply_describe_item_t *)op->buf;
                    for (int i = 0; i < op->reply.hdr.retval; i++)
                    {
                        if (!parent->json_output || parent->is_command_line)
                        {
#define FMT "{\"inode\":\"0x%jx\",\"stripe\":\"0x%jx\",\"part\":%u,\"osd_num\":%ju%s%s%s}"
                            printf(
                                (parent->json_output
                                    ? (count > 0 ? ",\n  " FMT : "  " FMT)
                                    : "0x%jx:0x%jx part %u on OSD %ju%s%s%s\n"),
#undef FMT
                                items[i].inode, items[i].stripe,
                                items[i].role, items[i].osd_num,
                                (items[i].loc_bad & LOC_CORRUPTED ? (parent->json_output ? ",\"corrupted\":true" : " corrupted") : ""),
                                (items[i].loc_bad & LOC_INCONSISTENT ? (parent->json_output ? ",\"inconsistent\":true" : " inconsistent") : ""),
                                (items[i].loc_bad & LOC_OUTDATED ? (parent->json_output ? ",\"outdated\":true" : " outdated") : "")
                            );
                        }
                        else
                        {
                            auto json_item = json11::Json::object {
                                { "inode", (uint64_t)items[i].inode },
                                { "stripe", (uint64_t)items[i].stripe },
                                { "part", (uint64_t)items[i].role },
                                { "osd_num", (uint64_t)items[i].osd_num },
                            };
                            if (items[i].loc_bad & LOC_CORRUPTED)
                                json_item["corrupted"] = true;
                            if (items[i].loc_bad & LOC_INCONSISTENT)
                                json_item["inconsistent"] = true;
                            if (items[i].loc_bad & LOC_OUTDATED)
                                json_item["outdated"] = true;
                            describe_items.push_back(json_item);
                        }
                        count++;
                    }
                }
                delete op;
                parent->waiting--;
                if (!parent->waiting)
                    loop();
            };
            parent->waiting++;
            parent->cli->execute_raw(only_osds[i], op);
        }
    resume_1:
        state = 1;
        if (parent->waiting > 0)
        {
            return;
        }
        if (parent->json_output && parent->is_command_line)
        {
            printf(count > 0 ? "\n]\n" : "]\n");
        }
        else
        {
            result.data = describe_items;
        }
        if (incomplete)
        {
            result.err = EIO;
            if (parent->json_output && parent->is_command_line)
                parent->json_output = false;
            result.text = "The listing is incomplete, see the messages above";
        }
        state = 100;
        describe_items.clear();
    }
};

std::function<bool(cli_result_t &)> cli_tool_t::start_describe(json11::Json cfg)
{
    auto describer = new cli_describe_t();
    describer->parent = this;
    describer->options = cfg;
    return [describer](cli_result_t & result)
    {
        describer->loop();
        if (describer->is_done())
        {
            result = describer->result;
            delete describer;
            return true;
        }
        return false;
    };
}
