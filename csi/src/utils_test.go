// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

package vitastor

import (
    "os"
    "path/filepath"
    "testing"
)

func testMapUblkOutput(t *testing.T, script string, wantErr bool)
{
    stateDir := t.TempDir()
    fakeUblk := filepath.Join(stateDir, "vitastor-ublk")
    if err := os.WriteFile(fakeUblk, []byte(script), 0755); err != nil
    {
        t.Fatal(err)
    }
    oldUblkBinary := ublkBinary
    ublkBinary = fakeUblk
    defer func() { ublkBinary = oldUblkBinary }()

    devicePath, err := mapUblk(stateDir+"/", "pool/image", "", false, "")
    if wantErr && err == nil
    {
        t.Fatalf("mapUblk succeeded with devicePath %q, expected error", devicePath)
    }
    if !wantErr && err != nil
    {
        t.Fatalf("mapUblk failed: %v", err)
    }
    matches, globErr := filepath.Glob(stateDir + "/vitastor-tmp-*.pid")
    if globErr != nil
    {
        t.Fatal(globErr)
    }
    if len(matches) != 0
    {
        t.Fatalf("temporary pidfiles leaked: %v", matches)
    }
}

func TestMapUblkCleansTempPidfileOnError(t *testing.T)
{
    testMapUblkOutput(t, "#!/bin/sh\nexit 1\n", true)
}

func TestMapUblkRejectsUnexpectedDevicePath(t *testing.T)
{
    testMapUblkOutput(t, "#!/bin/sh\necho /dev/custom\nexit 0\n", true)
}

func TestMapUblkCleansTempPidfileOnEmptyOutput(t *testing.T)
{
    testMapUblkOutput(t, "#!/bin/sh\nexit 0\n", true)
}
