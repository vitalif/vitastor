#!/bin/bash -ex

# Test that modify --rename --with-snapshots renames snapshots <image>@* with the image

. `dirname $0`/common.sh

wait_etcd

$ETCDCTL put /vitastor/config/pools '{"1":{"name":"testpool","scheme":"replicated","pg_size":2,"pg_minsize":1,"pg_count":1,"failure_domain":"osd"}}'

$VITASTOR_CLI create -s 1G --pool testpool testimg
$VITASTOR_CLI snap-create testimg@snap1
$VITASTOR_CLI snap-create testimg@snap2
$VITASTOR_CLI create -s 1G --pool testpool testimg2

$VITASTOR_CLI modify testimg --rename newimg --with-snapshots

names=$($VITASTOR_CLI ls --json | jq -r '[.[].name] | sort | join(" ")')
[[ "$names" == "newimg newimg@snap1 newimg@snap2 testimg2" ]] || \
    format_error "Snapshots should follow the renamed image, got: $names"
idx=$($ETCDCTL get --prefix --keys-only /vitastor/index/image/ | grep . | sort | tr '\n' ' ')
[[ "$idx" == "/vitastor/index/image/newimg /vitastor/index/image/newimg@snap1 /vitastor/index/image/newimg@snap2 /vitastor/index/image/testimg2 " ]] || \
    format_error "Name index should follow the rename, got: $idx"
$VITASTOR_CLI ls --json | jq -e '[.[] | select(.name == "newimg" and .parent_name == "newimg@snap2")] | length == 1' || \
    format_error "newimg should keep newimg@snap2 as its parent"

# A taken <new name>@* refuses the rename and changes nothing
$VITASTOR_CLI modify testimg2 --rename ghost@old
r=0
$VITASTOR_CLI modify newimg --rename ghost --with-snapshots || r=$?
if [[ $r != 17 ]]; then
    format_error "Rename onto a name with existing snapshot ghost@old should fail with EEXIST (17), but exited with $r"
fi
names=$($VITASTOR_CLI ls --json | jq -r '[.[].name] | sort | join(" ")')
[[ "$names" == "ghost@old newimg newimg@snap1 newimg@snap2" ]] || \
    format_error "Refused rename should change nothing, got: $names"

# Without --with-snapshots only the image is renamed
$VITASTOR_CLI modify newimg --rename otherimg
names=$($VITASTOR_CLI ls --json | jq -r '[.[].name] | sort | join(" ")')
[[ "$names" == "ghost@old newimg@snap1 newimg@snap2 otherimg" ]] || \
    format_error "Rename without --with-snapshots should keep snapshot names, got: $names"

# A layer marked as deleted refuses new snapshots
$VITASTOR_CLI modify otherimg --deleted 1
r=0
$VITASTOR_CLI snap-create otherimg@snap3 || r=$?
if [[ $r != 2 ]]; then
    format_error "snap-create on a deleted layer should fail with ENOENT (2), but exited with $r"
fi
names=$($VITASTOR_CLI ls --json | jq -r '[.[].name] | sort | join(" ")')
[[ "$names" == "ghost@old newimg@snap1 newimg@snap2 otherimg" ]] || \
    format_error "Refused snap-create should change nothing, got: $names"

format_green OK
