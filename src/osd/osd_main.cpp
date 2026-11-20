// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 (see README.md for details)

#include "epoll_manager.h"
#include "etcd_state_client_http.h"
#include "osd.h"

#include <sys/prctl.h>
#include <signal.h>
#include <unistd.h>

static osd_t *osd = NULL;
static volatile sig_atomic_t stop_signal = 0;

// Only async-signal-safe calls are allowed here, the OSD is stopped by the main loop
static void handle_sigint(int sig)
{
    if (stop_signal)
    {
        _exit(0);
    }
    stop_signal = 1;
}

static const char* help_text =
    "Vitastor OSD (block object storage daemon) " VITASTOR_VERSION "\n"
    "(c) Vitaliy Filippov, 2019+ (VNPL-1.1)\n"
    "\n"
    "OSDs are usually started by vitastor-disk.\n"
    "Manual usage: vitastor-osd [--option value] ...\n"
;

int main(int narg, char *args[])
{
    setvbuf(stdout, NULL, _IONBF, 0);
    setvbuf(stderr, NULL, _IONBF, 0);
    if (sizeof(osd_any_op_t) > OSD_PACKET_SIZE ||
        sizeof(osd_any_reply_t) > OSD_PACKET_SIZE)
    {
        perror("BUG: too small packet size");
        return 1;
    }
    json11::Json::object config;
    for (int i = 1; i < narg; i++)
    {
        if (args[i][0] == '-' && args[i][1] == '-' && i < narg-1)
        {
            char *opt = args[i]+2;
            config[std::string(opt)] = std::string(args[++i]);
        }
        else if (!strcmp(args[i], "--help"))
        {
            printf("%s", help_text);
            return 0;
        }
    }
    if (!config.size())
    {
        printf("%s", help_text);
        return 1;
    }
    char osdname[16] = { 0 };
    snprintf(osdname, 16, "osd%ju", config["osd_num"].uint64_value());
    prctl(PR_SET_NAME, (unsigned long)osdname, 0, 0, 0);
    signal(SIGINT, handle_sigint);
    signal(SIGTERM, handle_sigint);
    ring_loop_t *ringloop = new ring_loop_t(RINGLOOP_DEFAULT_SIZE);
    epoll_manager_t *epmgr = new epoll_manager_t(ringloop);
    auto st_cli = new etcd_state_client_http_t(epmgr->tfd);
    try
    {
        osd = new osd_t(
            config, ringloop, epmgr->tfd, std::unique_ptr<etcd_state_client_t>(st_cli),
            [ringloop, tfd = epmgr->tfd](blockstore_config_t & cfg)
            {
                return blockstore_i::create(cfg, ringloop, tfd);
            }
        );
    }
    catch (std::exception & e)
    {
        fprintf(stderr, "%s\n", e.what());
        return 1;
    }
    osd->start();
    bool force_stopping = false;
    while (1)
    {
        ringloop->loop();
        if (stop_signal && !force_stopping)
        {
            force_stopping = true;
            osd->force_stop(0);
        }
        ringloop->wait();
    }
    delete osd;
    delete epmgr;
    delete ringloop;
    return 0;
}
