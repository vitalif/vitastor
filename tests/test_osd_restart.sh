#!/bin/bash -ex

. `dirname $0`/run_3osds.sh

state_rev()
{
    $ETCDCTL get --write-out=json /vitastor/osd/state/1 | jq -r '.kvs[0].mod_revision'
}

osd1_listens()
{
    ss -Hltnp | grep -q "pid=$OSD1_PID,"
}

# A killed OSD can't revoke its lease, so its state key outlives it.
# The restarted OSD has to wait for that lease to expire instead of exiting,
# and it must not listen until then
old_rev=$(state_rev)
kill -9 $OSD1_PID
start_osd 1
wait_condition 30 "grep -q 'waiting .* for its lease to expire' ./testdata/osd1.log" "OSD 1 wait"
if osd1_listens; then
    format_error "OSD 1 listens while it waits for the old lease"
fi
wait_condition 60 "[[ \$(state_rev) -gt $old_rev ]]" "OSD 1 restart"
new_rev=$(state_rev)
osd1_listens

# A second OSD with the same number has to give up while the first one is alive
osd1_pid=$OSD1_PID
start_osd_on 1 $(osd_dev dup)
dup_pid=$OSD1_PID
OSD1_PID=$osd1_pid
wait_condition 120 "! kill -0 $dup_pid" "Second OSD 1 exit"
wait $dup_pid && format_error "Second OSD 1 exited with success"
kill -0 $OSD1_PID
if [[ $(state_rev) != $new_rev ]]; then
    format_error "Second OSD 1 replaced the state of the first one"
fi

format_green OK
