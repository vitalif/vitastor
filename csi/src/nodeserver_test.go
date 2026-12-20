// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

package vitastor

import (
    "fmt"
    "os"
    "path/filepath"
    "reflect"
    "testing"

    "k8s.io/utils/mount"
)

func TestNfsHashIncludesPool(t *testing.T)
{
    a := getNfsHash(map[string]string{ "configPath": "/etc/vitastor/vitastor.conf", "vitastorfs": "testfs", "pool": "poolA" })
    b := getNfsHash(map[string]string{ "configPath": "/etc/vitastor/vitastor.conf", "vitastorfs": "testfs", "pool": "poolB" })
    if a == b
    {
        t.Fatalf("NFS state hash must differ for different pools: %s", a)
    }
    a2 := getNfsHash(map[string]string{ "configPath": "/etc/vitastor/vitastor.conf", "vitastorfs": "testfs", "pool": "poolA" })
    if a != a2
    {
        t.Fatalf("NFS state hash must be stable: %s != %s", a, a2)
    }
}

func TestCollectActiveNFS(t *testing.T)
{
    mounts := []mount.MountInfo{
        {
            Root:         "/",
            Source:       "127.0.0.1:/",
            MountPoint:   "/var/lib/kubelet/plugins/csi.vitastor.io/nfs/hash",
            FsType:       "nfs",
            MountOptions: []string{"rw", "relatime"},
            SuperOptions: []string{"rw", "vers=3", "port=45059"},
        },
        {
            // This is how NFS subdirectory bind mounts appear on Linux 6.19:
            // Root is still / and the subdirectory is only visible in Source.
            Root:         "/",
            Source:       "127.0.0.1:/pvc-one",
            MountPoint:   "/var/lib/kubelet/pods/pod-one/volumes/kubernetes.io~csi/pvc-one/mount",
            FsType:       "nfs",
            MountOptions: []string{"rw", "relatime"},
            SuperOptions: []string{"rw", "vers=3", "port=45059"},
        },
        {
            Root:         "/",
            Source:       "127.0.0.1:/pvc-two",
            MountPoint:   "/var/lib/kubelet/pods/pod-two/volumes/kubernetes.io~csi/pvc-two/mount",
            FsType:       "nfs",
            MountOptions: []string{"rw", "relatime"},
            SuperOptions: []string{"rw", "vers=3", "port=45059"},
        },
        {
            // Older kernels expose the bind-mounted subdirectory in Root.
            Root:         "/pvc-three",
            Source:       "127.0.0.1:/",
            MountPoint:   "/var/lib/kubelet/pods/pod-three/volumes/kubernetes.io~csi/pvc-three/mount",
            FsType:       "nfs",
            MountOptions: []string{"rw", "relatime"},
            SuperOptions: []string{"rw", "vers=3", "port=45059"},
        },
        {
            Root:         "/",
            Source:       "server:/other",
            MountPoint:   "/mnt/other",
            FsType:       "nfs",
            MountOptions: []string{"rw"},
            SuperOptions: []string{"rw", "port=2049"},
        },
    }

    got := collectActiveNFS(mounts)
    want := map[int][]string{
        45059: {
            "/var/lib/kubelet/pods/pod-one/volumes/kubernetes.io~csi/pvc-one/mount",
            "/var/lib/kubelet/pods/pod-two/volumes/kubernetes.io~csi/pvc-two/mount",
            "/var/lib/kubelet/pods/pod-three/volumes/kubernetes.io~csi/pvc-three/mount",
        },
    }
    if (!reflect.DeepEqual(got, want))
    {
        t.Fatalf("unexpected active NFS mounts: got %#v, want %#v", got, want)
    }
}

func TestIsNfsRootMounted(t *testing.T)
{
    ns := &NodeServer{
        mounter: mount.NewFakeMounter([]mount.MountPoint{
            { Device: "127.0.0.1:/", Path: "/mnt/nfs-root", Type: "nfs" },
            { Device: "127.0.0.1:/", Path: "/mnt/nfs4-root", Type: "nfs4" },
            { Device: "/dev/sdb", Path: "/mnt/local", Type: "ext4" },
        }),
    }
    for _, c := range []struct {
        path string
        want bool
    }{
        { "/mnt/nfs-root", true },
        { "/mnt/nfs-root/", true },
        { "/mnt/nfs4-root", true },
        { "/mnt/local", false },
        { "/mnt/not-mounted", false },
    }{
        got, err := ns.isNfsRootMounted(c.path)
        if (err != nil || got != c.want)
        {
            t.Fatalf("isNfsRootMounted(%q) = %v, %v; want %v, nil", c.path, got, err, c.want)
        }
    }
}

func TestNfsDaemonAlive(t *testing.T)
{
    dir := t.TempDir()
    pidFile := filepath.Join(dir, "test.pid")
    if (nfsDaemonAlive(pidFile))
    {
        t.Fatalf("missing pid file reported as alive")
    }
    if (os.WriteFile(pidFile, []byte(fmt.Sprintf("%d\n", os.Getpid())), 0600) != nil)
    {
        t.Fatalf("failed to write pid file")
    }
    if (!nfsDaemonAlive(pidFile))
    {
        t.Fatalf("current process pid reported as dead")
    }
    if (os.WriteFile(pidFile, []byte(fmt.Sprintf("%d\n", 99999999)), 0600) != nil)
    {
        t.Fatalf("failed to write dead pid file")
    }
    if (nfsDaemonAlive(pidFile))
    {
        t.Fatalf("non-existent pid reported as alive")
    }
}
