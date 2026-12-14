#!/bin/bash -ex

# Recovery must switch to another PG after recovery_pg_switch operations instead of
# recovering PGs one by one

OSD_COUNT=4
PG_COUNT=16
PG_MINSIZE=1
IMMEDIATE_COMMIT=1
GLOBAL_CONFIG=',"client_enable_writeback":false,"osd_out_time":1,"recovery_pg_switch":32'

. `dirname $0`/run_3osds.sh

pool_clean()
{
    $ETCDCTL get /vitastor/pg/state/1/ --prefix --print-value-only | jq -s -e '[ .[] | select(.state == ["active"] or .state == ["active", "left_on_dead"]) ] | length == '$PG_COUNT
}

# 128 objects of 128 KB in each PG
$VITASTOR_FIO -bs=1M -direct=1 -iodepth=4 -rw=write -pool=1 -inode=1 -size=256M

kill -9 $OSD4_PID
sleep 5
wait_condition 120 pool_clean "Recovery"

# Longest run of operations in one PG and the number of PGs, for each OSD and kind
for i in 1 2 3; do
    for kind in degraded misplaced; do
        perl -ne 'if (/Submitting recovery operation for [0-9a-f]+:([0-9a-f]+) \('$kind'\)/) {
            $pg = int(hex($1) / 131072) % '$PG_COUNT'; if ($pg ne $last) { $last = $pg; $run = 0 }
            $run++; $max = $run if $run > $max; $seen{$pg} = 1 }
            END { print "$max ".scalar(keys %seen)."\n" if $max }' ./testdata/osd$i.log
    done
done > ./testdata/pg_runs.txt
cat ./testdata/pg_runs.txt

if ! awk '$2 > 1 { n++ } END { exit !n }' ./testdata/pg_runs.txt; then
    format_error "No OSD recovered more than one PG, the test didn't check anything"
fi
if awk '$2 > 1 && $1 > 32 { bad++ } END { exit !bad }' ./testdata/pg_runs.txt; then
    format_error "Recovery didn't switch to another PG after recovery_pg_switch operations"
fi

format_green OK
