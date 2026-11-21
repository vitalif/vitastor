#!/bin/bash -ex

# Recovery to a full OSD should pause the PG and retry later, not spin on ENOSPC

OSD_SIZE=128
PG_COUNT=8
PG_MINSIZE=1
GLOBAL_CONFIG=',"client_retry_enospc":false,"osd_backfillfull_ratio":10'

. `dirname $0`/run_3osds.sh

pgs_on_osd3()
{
    $ETCDCTL get /vitastor/pg/config --print-value-only | jq -s '[ .[0].items["1"][] | select(.osd_set | any(.[]; tostring == "3")) ] | length'
}

pool_clean()
{
    $ETCDCTL get /vitastor/pg/state/$1/ --prefix --print-value-only | jq -s -e '[ .[] | select(.state == ["active"]) ] | length == '$2
}

# Pool 1 on OSD 1 and 2, pool 2 on OSD 3
$ETCDCTL put /vitastor/config/osd/1 '{"tags":["a"]}'
$ETCDCTL put /vitastor/config/osd/2 '{"tags":["a"]}'
$ETCDCTL put /vitastor/config/osd/3 '{"tags":["b"]}'
POOL1='"1":{'$POOLCFG',"pg_size":2,"pg_minsize":1,"pg_count":'$PG_COUNT
POOL2='"2":{"name":"fill","scheme":"replicated","failure_domain":"osd","pg_size":1,"pg_minsize":1,"pg_count":1,"osd_tags":["b"]}'
$ETCDCTL put /vitastor/config/pools '{'$POOL1',"osd_tags":["a"]},'$POOL2'}'
wait_condition 60 '[[ $(pgs_on_osd3) -eq 0 ]] && pool_clean 1 $PG_COUNT && pool_clean 2 1' "Moving pool 1 off OSD 3"

$VITASTOR_FIO -bs=1M -direct=1 -iodepth=4 -rw=write -pool=1 -inode=1 -size=32M

# Fill OSD 3 up
if $VITASTOR_FIO -bs=1M -direct=1 -iodepth=4 -rw=write -pool=2 -inode=1 -size=256M; then
    format_error "Should get ENOSPC, but didn't"
fi

# Move pool 1 back to all OSDs, its recovery to OSD 3 now fails with ENOSPC
$ETCDCTL put /vitastor/config/pools '{'$POOL1'},'$POOL2'}'
wait_condition 60 '[[ $(pgs_on_osd3) -gt 0 ]]' "Moving pool 1 to OSD 3"
wait_condition 30 "grep -q 'Recovery operation failed.*error -28' ./testdata/osd*.log" "Recovery ENOSPC"
sleep 15
FAILS=$(cat ./testdata/osd*.log | grep -c 'Recovery operation failed.*error -28')
if [[ $FAILS -gt 100 ]]; then
    format_error "Recovery retried ENOSPC $FAILS times"
fi
if ! grep -q 'Recovery operation failed.*error -28, retrying in 4000 ms' ./testdata/osd*.log; then
    format_error "Recovery pause didn't grow"
fi

# Free OSD 3, the paused recovery should resume and finish
$VITASTOR_CLI rm-data --pool 2 --inode 1
wait_condition 120 "pool_clean 1 $PG_COUNT" "Recovery after freeing space"

format_green OK
