#!/bin/bash -ex

# Deleting the only chunk of an incomplete EC object's newest version with fix --check no
# must not make scrub forget the object: its previous version is still on the other OSDs,
# and fix must make the object state correct online, without re-peering the PG

SCHEME=ec
IMMEDIATE_COMMIT=1
. `dirname $0`/run_3osds.sh

OBJ_SIZE=$((128*1024*PG_DATA_SIZE))
LONE=$($ETCDCTL get /vitastor/pg/config --print-value-only | jq -r '.items["1"]["1"].osd_set[0]')
OTHERS=$($ETCDCTL get /vitastor/pg/config --print-value-only | jq -r '.items["1"]["1"].osd_set[1:][]')

stop_others()
{
    for i in $OTHERS; do
        eval kill -9 \$OSD${i}_PID
        eval wait \$OSD${i}_PID || true
        $ETCDCTL del /vitastor/osd/state/$i
    done
}

$VITASTOR_CLI create -s $OBJ_SIZE testimg
dd if=/dev/urandom of=./testdata/bin/a.bin bs=$OBJ_SIZE count=1
dd if=/dev/urandom of=./testdata/bin/b.bin bs=$OBJ_SIZE count=1

# Version A on all OSDs, saved on all OSDs except $LONE
$VITASTOR_CLI dd if=./testdata/bin/a.bin oimg=testimg bs=$OBJ_SIZE conv=nocreat
stop_others
for i in $OTHERS; do
    cp --sparse=always ./testdata/bin/test_osd$i.bin ./testdata/bin/saved_osd$i.bin
done
for i in $OTHERS; do
    start_osd $i
done
wait_up 60

# Version B on all OSDs, then roll the other OSDs back to version A:
# B is left only as part 0 on $LONE and the object becomes incomplete
$VITASTOR_CLI dd if=./testdata/bin/b.bin oimg=testimg bs=$OBJ_SIZE conv=nocreat
stop_others
for i in $OTHERS; do
    cp --sparse=always ./testdata/bin/saved_osd$i.bin ./testdata/bin/test_osd$i.bin
    start_osd $i
done
wait_condition 60 "$ETCDCTL get /vitastor/pg/state/1/1 --print-value-only | jq -e '(.state | index(\"active\")) and (.state | index(\"has_incomplete\"))'" "PG peering with rolled back OSDs"
OBJ=$($VITASTOR_CLI describe --object-state incomplete --json | jq -r -e '.[0] | .inode+":"+.stripe')

# Removing B leaves 4 parts of A, enough to read it
PRIMARY=$($ETCDCTL get /vitastor/pg/state/1/1 --print-value-only | jq -r .primary)
PEERINGS=$(grep -c 'is peering' ./testdata/osd$PRIMARY.log)
$VITASTOR_CLI fix --objects $OBJ --bad-osds $LONE --part 0 --check no
$VITASTOR_CLI dd iimg=testimg of=./testdata/bin/read.bin bs=$OBJ_SIZE
if ! cmp ./testdata/bin/a.bin ./testdata/bin/read.bin; then
    format_error "Object read after fix differs from version A"
fi

# Recovery must restore part 0 of A on $LONE
wait_up 60
$VITASTOR_CLI dd iimg=testimg of=./testdata/bin/read.bin bs=$OBJ_SIZE
if ! cmp ./testdata/bin/a.bin ./testdata/bin/read.bin; then
    format_error "Object read after recovery differs from version A"
fi
if [[ $(grep -c 'is peering' ./testdata/osd$PRIMARY.log) != $PEERINGS ]]; then
    format_error "PG was re-peered after fix"
fi

format_green OK
