// Copyright (c) Vitaliy Filippov, 2019+
// License: VNPL-1.1 or GNU GPL-2.0+ (see README.md for details)

package vitastor

import (
    "context"
    "crypto/sha1"
    "encoding/hex"
    "encoding/json"
    "fmt"
    "os"
    "os/exec"
    "path/filepath"
    "regexp"
    "strconv"
    "strings"
    "sync"
    "syscall"
    "time"

    "google.golang.org/grpc/codes"
    "google.golang.org/grpc/status"
    "k8s.io/utils/mount"
    utilexec "k8s.io/utils/exec"

    "github.com/container-storage-interface/spec/lib/go/csi"
    "github.com/kubernetes-csi/csi-lib-utils/protosanitizer"
    "k8s.io/klog"
)

// NodeServer struct of Vitastor CSI driver with supported methods of CSI node server spec.
type NodeServer struct
{
    *Driver
    method          MountMethod
    stateDir        string
    nfsStageDir     string
    mounter         mount.Interface
    restartInterval time.Duration
    mu              sync.Mutex
    cond            *sync.Cond
    volumeLocks     map[string]bool
}

type DeviceState struct
{
    ConfigPath string `json:"configPath"`
    VdpaId     string `json:"vdpaId"`
    Image      string `json:"image"`
    Blockdev   string `json:"blockdev"`
    Readonly   bool   `json:"readonly"`
    PidFile    string `json:"pidFile"`
}

type NfsState struct
{
    ConfigPath string `json:"configPath"`
    FsName     string `json:"fsName"`
    Pool       string `json:"pool"`
    Path       string `json:"path"`
    Port       int    `json:"port"`
}

// NewNodeServer create new instance node
func NewNodeServer(driver *Driver) *NodeServer
{
    stateDir := os.Getenv("STATE_DIR")
    if (stateDir == "")
    {
        stateDir = "/run/vitastor-csi"
    }
    if (stateDir[len(stateDir)-1] != '/')
    {
        stateDir += "/"
    }
    nfsStageDir := os.Getenv("NFS_STAGE_DIR")
    if (nfsStageDir == "")
    {
        nfsStageDir = "/var/lib/kubelet/plugins/csi.vitastor.io/nfs"
    }
    ns := &NodeServer{
        Driver:      driver,
        method:      selectMountMethod(),
        stateDir:    stateDir,
        nfsStageDir: nfsStageDir,
        mounter:     mount.New(""),
        volumeLocks: make(map[string]bool),
    }
    ns.cond = sync.NewCond(&ns.mu)
    dur, err := time.ParseDuration(os.Getenv("RESTART_INTERVAL"))
    if (err != nil)
    {
        dur = 10 * time.Second
    }
    ns.restartInterval = dur
    if (ns.restartInterval != time.Duration(0))
    {
        if (ns.method == MOUNT_VDUSE)
        {
            ns.restoreVduseDaemons()
        }
        else if (ns.method == MOUNT_UBLK)
        {
            ns.restoreUblkDaemons()
        }
        ns.restoreNfsDaemons()
        go ns.restarter()
    }
    return ns
}

func (ns *NodeServer) lockVolume(lockId string)
{
    ns.mu.Lock()
    defer ns.mu.Unlock()
    for (ns.volumeLocks[lockId])
    {
        ns.cond.Wait()
    }
    ns.volumeLocks[lockId] = true
    ns.cond.Broadcast()
}

func (ns *NodeServer) unlockVolume(lockId string)
{
    ns.mu.Lock()
    defer ns.mu.Unlock()
    delete(ns.volumeLocks, lockId)
    ns.cond.Broadcast()
}

func (ns *NodeServer) restarter()
{
    // Restart dead storage daemons at regular intervals. Otherwise volume I/O
    // may hang and may even lead to a kernel panic if panic_on_hung_task is set.
    ticker := time.NewTicker(ns.restartInterval)
    defer ticker.Stop()
    for
    {
        <-ticker.C
        if (ns.method == MOUNT_VDUSE)
        {
            ns.restoreVduseDaemons()
        }
        else if (ns.method == MOUNT_UBLK)
        {
            ns.restoreUblkDaemons()
        }
        ns.restoreNfsDaemons()
    }
}

func (ns *NodeServer) restoreVduseDaemons()
{
    if st, err := os.Stat(ns.stateDir); err != nil || !st.IsDir()
    {
        klog.Warningf("state dir %s is not available, skipping VDUSE recovery", ns.stateDir)
        return
    }
    pattern := ns.stateDir+"vitastor-vduse-*.json"
    stateFiles, err := filepath.Glob(pattern)
    if (err != nil)
    {
        klog.Errorf("failed to list %s: %v", pattern, err)
    }
    devList := make(map[string]interface{})
    // example output: {"dev":{"test1":{"type":"block","mgmtdev":"vduse","vendor_id":0,"max_vqs":16,"max_vq_size":128}}}
    devListJSON, _, err := system("/sbin/vdpa", "-j", "dev", "list")
    if (err != nil)
    {
        return
    }
    err = json.Unmarshal(devListJSON, &devList)
    devs, ok := devList["dev"].(map[string]interface{})
    if (err != nil || !ok)
    {
        klog.Errorf("/sbin/vdpa -j dev list returned bad JSON (error %v): %v", err, string(devListJSON))
        return
    }
    for _, stateFile := range stateFiles
    {
        ns.checkVduseState(stateFile, devs)
    }
    ns.cleanOrphanVduseDevices(devs)
}

func (ns *NodeServer) checkVduseState(stateFile string, devs map[string]interface{})
{
    // Check if VDPA device is still added to the bus
    vdpaId := filepath.Base(stateFile)
    vdpaId = vdpaId[0:len(vdpaId)-5]
    if (devs[vdpaId] == nil)
    {
        // Unused, clean it up
        unmapVduseById(ns.stateDir, vdpaId)
        return
    }

    // Read state file
    stateJSON, err := os.ReadFile(stateFile)
    if (err != nil)
    {
        klog.Warningf("error reading state file %v: %v", stateFile, err)
        return
    }
    var state DeviceState
    err = json.Unmarshal(stateJSON, &state)
    if (err != nil)
    {
        klog.Warningf("state file %v contains invalid JSON (error %v): %v", stateFile, err, string(stateJSON))
        return
    }

    // Lock volume
    ns.lockVolume(state.ConfigPath+":block:"+state.Image)
    defer ns.unlockVolume(state.ConfigPath+":block:"+state.Image)

    // Recheck state file after locking
    _, err = os.ReadFile(stateFile)
    if (err != nil)
    {
        klog.Warningf("state file %v disappeared, skipping volume", stateFile)
        return
    }

    // Check if the storage daemon is still active
    pidFile := ns.stateDir + vdpaId + ".pid"
    exists := false
    proc, err := findByPidFile(pidFile)
    if (err == nil)
    {
        exists = proc.Signal(syscall.Signal(0)) == nil
    }
    if (!exists)
    {
        // Restart daemon
        klog.Warningf("restarting storage daemon for volume %v (VDPA ID %v)", state.Image, vdpaId)
        err = startStorageDaemon(vdpaId, state.Image, pidFile, state.ConfigPath, state.Readonly)
        if (err != nil)
        {
            klog.Warningf("failed to restart storage daemon for volume %v: %v", state.Image, err)
            // The image is gone (deleted while the daemon was down): retrying every check forever
            // only spams the log. Drop the state; the device itself is handled by unmapVduseById
            // (deleted if no disk is bound, otherwise left alone — deleting it would hang).
            if (strings.Contains(err.Error(), "does not exist"))
            {
                klog.Errorf("image %v of VDPA device %v no longer exists: giving up on it", state.Image, vdpaId)
                unmapVduseById(ns.stateDir, vdpaId)
            }
        }
    }
}

// cleanOrphanVduseDevices removes vitastor-vduse-* VDPA devices that have no state file and no
// bound block device: leftovers of attach attempts that failed before virtio-blk probed them
// (the daemon was killed first). Devices with a bound disk are only reported.
func (ns *NodeServer) cleanOrphanVduseDevices(devs map[string]interface{})
{
    for vdpaId := range devs
    {
        if (!strings.HasPrefix(vdpaId, "vitastor-vduse-"))
        {
            continue
        }
        if _, err := os.Stat(ns.stateDir + vdpaId + ".json"); err == nil
        {
            continue
        }
        if (vduseBlockDev(vdpaId) != "")
        {
            klog.Errorf("VDPA device %s has a bound block device but no state file: not touching it (deleting a device without a live daemon hangs the kernel)", vdpaId)
            continue
        }
        klog.Warningf("removing orphan VDPA device %s (no state file, no block device)", vdpaId)
        if _, _, err := system("/sbin/vdpa", "-j", "dev", "del", vdpaId); err != nil
        {
            klog.Errorf("failed to remove orphan VDPA device %s: %v", vdpaId, err)
        }
    }
}

func (ns *NodeServer) restoreUblkDaemons()
{
    pattern := ns.stateDir+"vitastor-ublk-*.json"
    stateFiles, err := filepath.Glob(pattern)
    if (err != nil)
    {
        klog.Errorf("failed to list %s: %v", pattern, err)
    }
    if (len(stateFiles) == 0)
    {
        return
    }
    for _, stateFile := range stateFiles
    {
        deviceNum := stateFile[len(ns.stateDir) + len("vitastor-ublk-") :]
        deviceNum = deviceNum[0:len(deviceNum)-5]
        ns.checkUblkState(deviceNum)
    }
}

func (ns *NodeServer) checkUblkState(deviceNum string)
{
    // Check if the ublk daemon is still active

    // Read state file
    stateFile := ns.stateDir + "vitastor-ublk-" + deviceNum + ".json"
    stateJSON, err := os.ReadFile(stateFile)
    if (err != nil)
    {
        klog.Warningf("error reading state file %v: %v", stateFile, err)
        return
    }
    var state DeviceState
    err = json.Unmarshal(stateJSON, &state)
    if (err != nil)
    {
        klog.Warningf("state file %v contains invalid JSON (error %v): %v", stateFile, err, string(stateJSON))
        return
    }

    // Lock volume
    ns.lockVolume(state.ConfigPath+":block:"+state.Image)
    defer ns.unlockVolume(state.ConfigPath+":block:"+state.Image)

    // Recheck state file after locking
    _, err = os.ReadFile(stateFile)
    if (err != nil)
    {
        klog.Warningf("state file %v disappeared, skipping volume", stateFile)
        return
    }

    // Check if the vitastor-ublk process is still active
    pidFile := ns.stateDir + "vitastor-ublk-" + deviceNum + ".pid"
    exists := false
    proc, err := findByPidFile(pidFile)
    if (err == nil)
    {
        exists = proc.Signal(syscall.Signal(0)) == nil
    }
    if (!exists)
    {
        // The device itself is gone (unmapped by hand, or removed after its server died): there is
        // nothing to recover, and retrying on every check forever only fills the log.
        _, statErr := os.Stat("/dev/ublkb"+deviceNum)
        if (os.IsNotExist(statErr))
        {
            klog.Errorf("UBLK device /dev/ublkb%v of volume %v no longer exists: dropping its state", deviceNum, state.Image)
            os.Remove(stateFile)
            os.Remove(pidFile)
            return
        }
        // Restart daemon
        klog.Warningf("recovering UBLK device /dev/ublkb%v for volume %v", deviceNum, state.Image)
        _, err = mapUblk(ns.stateDir, state.Image, state.ConfigPath, state.Readonly, "/dev/ublkb"+deviceNum)
        if (err != nil)
        {
            klog.Warningf("failed to recover ublk device for volume %v: %v", state.Image, err)
        }
    }
}

func (ns *NodeServer) restoreNfsDaemons()
{
    pattern := ns.stateDir+"vitastor-nfs-*.json"
    stateFiles, err := filepath.Glob(pattern)
    if (err != nil)
    {
        klog.Errorf("failed to list %s: %v", pattern, err)
    }
    if (len(stateFiles) == 0)
    {
        return
    }
    // Check all state files and try to restore active mounts
    for _, stateFile := range stateFiles
    {
        ns.checkNfsState(stateFile)
    }
}

func (ns *NodeServer) readNfsState(stateFile string, allowNotExists bool) (*NfsState, error)
{
    stateJSON, err := os.ReadFile(stateFile)
    if (err != nil)
    {
        if (allowNotExists && os.IsNotExist(err))
        {
            return nil, nil
        }
        klog.Warningf("error reading state file %v: %v", stateFile, err)
        return nil, err
    }
    var state NfsState
    err = json.Unmarshal(stateJSON, &state)
    if (err != nil)
    {
        klog.Warningf("state file %v contains invalid JSON (error %v): %v", stateFile, err, string(stateJSON))
        return nil, err
    }
    return &state, nil
}

func (ns *NodeServer) checkNfsState(stateFile string)
{
    // Read state file to determine the lock ID
    state, err := ns.readNfsState(stateFile, false)
    if (err != nil)
    {
        return
    }
    // Lock FS
    lockId := state.ConfigPath+":fs:"+state.FsName
    ns.lockVolume(lockId)
    defer ns.unlockVolume(lockId)
    // Recheck state and mounts under the lock: publish/unpublish may have changed
    // both while this recovery attempt was waiting for the lock.
    state, err = ns.readNfsState(stateFile, true)
    if (err != nil || state == nil)
    {
        return
    }
    activeNfs, err := ns.listActiveNFS()
    if (err != nil)
    {
        return
    }
    pidFile := ns.stateDir + filepath.Base(stateFile)
    pidFile = pidFile[0:len(pidFile)-5] + ".pid"
    if (len(activeNfs[state.Port]) == 0)
    {
        // This is a stale state file. Remove the root staging mount before
        // stopping the daemon, otherwise a dead hidden NFS mount may remain.
        klog.Warningf("state file %v contains stale mount at port %d, removing it", stateFile, state.Port)
        mounted, merr := ns.isNfsRootMounted(state.Path)
        if (merr != nil)
        {
            klog.Warningf("failed to list mounts while removing stale NFS state %v: %v", stateFile, merr)
        }
        else if (mounted)
        {
            err = mount.CleanupMountPoint(state.Path, ns.mounter, false)
            if (err != nil)
            {
                klog.Errorf("failed to unmount stale NFS mount %v: %v", state.Path, err)
                return
            }
        }
        ns.stopNFS(stateFile, pidFile)
        return
    }
    // Check PID file
    exists := false
    proc, err := findByPidFile(pidFile)
    if (err == nil)
    {
        exists = proc.Signal(syscall.Signal(0)) == nil
    }
    if (!exists)
    {
        ns.restartNFS(state, pidFile)
    }
}

// NodeStageVolume mounts the volume to a staging path on the node.
func (ns *NodeServer) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error)
{
    klog.Infof("received node stage volume request %+v", protosanitizer.StripSecrets(req))

    ctxVars := make(map[string]string)
    err := json.Unmarshal([]byte(req.VolumeId), &ctxVars)
    if (err != nil)
    {
        return nil, status.Error(codes.Internal, "volume ID not in JSON format")
    }
    _, err = GetConnectionParams(ctxVars)
    if (err != nil)
    {
        return nil, err
    }
    volName := ctxVars["name"]

    if (ctxVars["vitastorfs"] != "")
    {
        return &csi.NodeStageVolumeResponse{}, nil
    }

    ns.lockVolume(ctxVars["configPath"]+":block:"+volName)
    defer ns.unlockVolume(ctxVars["configPath"]+":block:"+volName)

    targetPath := req.GetStagingTargetPath()
    isBlock := req.GetVolumeCapability().GetBlock() != nil

    // Check that it's not already mounted
    notmnt, err := mount.IsNotMountPoint(ns.mounter, targetPath)
    if (err == nil)
    {
        if (!notmnt)
        {
            // NodeStageVolume must be idempotent (CSI spec): kubelet stages the volumes of running pods
            // again after its own restart and retries forever on error. kubelet gives every volume
            // its own staging path, so what is mounted here is the requested volume
            klog.Infof("target path %s is already mounted, nothing to do", targetPath)
            return &csi.NodeStageVolumeResponse{}, nil
        }
        var finfo os.FileInfo
        finfo, err = os.Stat(targetPath)
        if (err != nil)
        {
            klog.Errorf("failed to stat %s: %v", targetPath, err)
            return nil, err
        }
        if (finfo.IsDir() != (!isBlock))
        {
            err = os.Remove(targetPath)
            if (err != nil)
            {
                klog.Errorf("failed to remove %s (to recreate it with correct type): %v", targetPath, err)
                return nil, err
            }
            err = os.ErrNotExist
        }
    }
    if (err != nil)
    {
        if (os.IsNotExist(err))
        {
            if (isBlock)
            {
                pathFile, err := os.OpenFile(targetPath, os.O_CREATE|os.O_RDWR, 0o600)
                if (err != nil)
                {
                    klog.Errorf("failed to create block device mount target %s with error: %v", targetPath, err)
                    return nil, err
                }
                err = pathFile.Close()
                if (err != nil)
                {
                    klog.Errorf("failed to close %s with error: %v", targetPath, err)
                    return nil, err
                }
            }
            else
            {
                err := os.MkdirAll(targetPath, 0777)
                if (err != nil)
                {
                    klog.Errorf("failed to create fs mount target %s with error: %v", targetPath, err)
                    return nil, err
                }
            }
        }
        else
        {
            return nil, err
        }
    }

    var devicePath, vdpaId string
    if (ns.method == MOUNT_UBLK)
    {
        devicePath, err = mapUblk(ns.stateDir, volName, ctxVars["configPath"], false, "")
    }
    else if (ns.method == MOUNT_VDUSE)
    {
        devicePath, vdpaId, err = mapVduse(ns.stateDir, volName, ctxVars, false)
    }
    else /* if (ns.method == MOUNT_NBD) */
    {
        devicePath, err = mapNbd(volName, ctxVars, false)
    }
    if (err != nil)
    {
        return nil, err
    }

    diskMounter := &mount.SafeFormatAndMount{Interface: ns.mounter, Exec: utilexec.New()}
    if (isBlock)
    {
        klog.Infof("bind-mounting %s to %s", devicePath, targetPath)
        err = diskMounter.Mount(devicePath, targetPath, "", []string{"bind"})
    }
    else
    {
        // Check existing format
        var existingFormat string
        existingFormat, err = diskMounter.GetDiskFormat(devicePath)
        if (err != nil)
        {
            klog.Errorf("failed to get disk format for path %s, error: %v", err)
            goto unmap
        }

        // Format the device (ext4 or xfs)
        fsType := req.GetVolumeCapability().GetMount().GetFsType()
        opt := req.GetVolumeCapability().GetMount().GetMountFlags()
        opt = append(opt, "_netdev")
        if ((req.VolumeCapability.AccessMode.Mode == csi.VolumeCapability_AccessMode_MULTI_NODE_READER_ONLY ||
            req.VolumeCapability.AccessMode.Mode == csi.VolumeCapability_AccessMode_SINGLE_NODE_READER_ONLY) &&
            !Contains(opt, "ro"))
        {
            opt = append(opt, "ro")
        }
        if (fsType == "xfs")
        {
            opt = append(opt, "nouuid")
        }
        readOnly := Contains(opt, "ro")
        if (existingFormat == "" && !readOnly)
        {
            switch fsType
            {
                case "ext4":
                    args := []string{"-m0", "-Enodiscard,lazy_itable_init=1,lazy_journal_init=1", devicePath}
                    _, err = systemCombined("mkfs.ext4", args...)
                case "xfs":
                    _, err = systemCombined("mkfs.xfs", "-K", devicePath)
            }
            if (err != nil)
            {
                goto unmap
            }
        }

        klog.Infof("formatting and mounting %s to %s with FS %s, options: %v", devicePath, targetPath, fsType, opt)
        err = diskMounter.FormatAndMount(devicePath, targetPath, fsType, opt)
        if (err == nil)
        {
            klog.Infof("successfully mounted %s to %s", devicePath, targetPath)
        }

        // Try to run online resize on mount.
        // FIXME: Implement online resize. It requires online resize support in vitastor-nbd.
        if (err == nil && existingFormat != "" && !readOnly)
        {
            switch (fsType)
            {
                case "ext4":
                    _, err = systemCombined("resize2fs", devicePath)
                case "xfs":
                    _, err = systemCombined("xfs_growfs", devicePath)
            }
        }
    }
    if (err != nil)
    {
        klog.Errorf(
            "failed to mount device path (%s) to path (%s) for volume (%s) error: %s",
            devicePath, targetPath, volName, err,
        )
        goto unmap
    }
    return &csi.NodeStageVolumeResponse{}, nil

unmap:
    if (ns.method == MOUNT_UBLK)
    {
        unmapUblk(ns.stateDir, devicePath)
    }
    else if (ns.method == MOUNT_VDUSE)
    {
        unmapVduseById(ns.stateDir, vdpaId)
    }
    else /* if (ns.method == MOUNT_NBD) */
    {
        unmapNbd(devicePath)
    }
    return nil, err
}

// NodeUnstageVolume unstages the volume from the staging path
func (ns *NodeServer) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error)
{
    klog.Infof("received node unstage volume request %+v", protosanitizer.StripSecrets(req))

    ctxVars := make(map[string]string)
    err := json.Unmarshal([]byte(req.VolumeId), &ctxVars)
    if (err != nil)
    {
        return nil, status.Error(codes.Internal, "volume ID not in JSON format")
    }
    volName := ctxVars["name"]

    if (ctxVars["vitastorfs"] != "")
    {
        return &csi.NodeUnstageVolumeResponse{}, nil
    }

    ns.lockVolume(ctxVars["configPath"]+":block:"+volName)
    defer ns.unlockVolume(ctxVars["configPath"]+":block:"+volName)

    targetPath := req.GetStagingTargetPath()
    devicePath, err := GetDeviceNameFromMount(targetPath)
    if (err != nil)
    {
        if (os.IsNotExist(err))
        {
            return nil, status.Error(codes.NotFound, "Target path not found")
        }
        return nil, err
    }
    if (devicePath == "")
    {
        // volume not mounted
        klog.Warningf("%s is not a mountpoint, deleting", targetPath)
        os.Remove(targetPath)
        return &csi.NodeUnstageVolumeResponse{}, nil
    }

    refList, err := ns.mounter.GetMountRefs(targetPath)
    if (err != nil)
    {
        return nil, err
    }
    if (len(refList) > 0)
    {
        klog.Warningf("%s is still referenced: %v", targetPath, refList)
    }

    // unmount
    err = mount.CleanupMountPoint(targetPath, ns.mounter, false)
    if (err != nil)
    {
        return nil, err
    }

    // unmap device
    if (len(refList) == 0)
    {
        if (ns.method == MOUNT_UBLK)
        {
            unmapUblk(ns.stateDir, devicePath)
        }
        else if (ns.method == MOUNT_VDUSE)
        {
            unmapVduse(ns.stateDir, devicePath)
        }
        else /* if (ns.method == MOUNT_NBD) */
        {
            unmapNbd(devicePath)
        }
    }

    return &csi.NodeUnstageVolumeResponse{}, nil
}

func getNfsHash(ctxVars map[string]string) string
{
    sum := sha1.Sum([]byte(ctxVars["configPath"]+":fs:"+ctxVars["vitastorfs"]+":"+ctxVars["pool"]))
    return hex.EncodeToString(sum[:])
}

// Mount or check if NFS is already mounted
func (ns *NodeServer) mountNFS(ctxVars map[string]string) (string, error)
{
    nfsHash := getNfsHash(ctxVars)
    stateFile := ns.stateDir+"vitastor-nfs-"+nfsHash+".json"
    pidFile := ns.stateDir+"vitastor-nfs-"+nfsHash+".pid"
    mountPath := ns.nfsStageDir+"/"+nfsHash
    state, err := ns.readNfsState(stateFile, true)
    if (err != nil)
    {
        return "", err
    }
    if (state != nil)
    {
        mounted, merr := ns.isNfsRootMounted(state.Path)
        if (merr != nil)
        {
            klog.Warningf("failed to list mounts while checking NFS state %v: %v", stateFile, merr)
        }
        if (state.Pool == ctxVars["pool"] &&
            filepath.Clean(state.Path) == filepath.Clean(mountPath) && mounted)
        {
            if (nfsDaemonAlive(pidFile))
            {
                return state.Path, nil
            }
            if (ns.restartNFS(state, pidFile) == nil)
            {
                return state.Path, nil
            }
        }
        // The state file may be left over from a crash between writing it and
        // mounting NFS, or the daemon/mount may be gone. Clean it up and remount
        // instead of trusting state.Path as an NFS mount.
        klog.Warningf("removing stale NFS state %v (path %v, port %d)", stateFile, state.Path, state.Port)
        if (mounted)
        {
            err = mount.CleanupMountPoint(state.Path, ns.mounter, false)
            if (err != nil)
            {
                klog.Errorf("failed to unmount stale NFS mount %v: %v", state.Path, err)
                return "", err
            }
        }
        ns.stopNFS(stateFile, pidFile)
    }
    err = os.MkdirAll(mountPath, 0777)
    if (err != nil)
    {
        return "", err
    }
    // Create a new mount
    state = &NfsState{
        ConfigPath: ctxVars["configPath"],
        FsName:     ctxVars["vitastorfs"],
        Pool:       ctxVars["pool"],
        Path:       mountPath,
    }
    klog.Infof("starting new NFS server for FS %v", state.FsName)
    stdout, _, err := system(
        "/usr/bin/vitastor-nfs", "start",
        "--pidfile", pidFile,
        "--bind", "127.0.0.1",
        "--port", "auto",
        "--config_path", state.ConfigPath,
        "--fs", state.FsName,
        "--pool", state.Pool,
        "--portmap", "0",
    )
    if (err != nil)
    {
        return "", err
    }
    match := regexp.MustCompile("Port: (\\d+)").FindStringSubmatch(string(stdout))
    if (match == nil)
    {
        klog.Errorf("failed to find port in vitastor-nfs output: %v", string(stdout))
        ns.stopNFS(stateFile, pidFile)
        return "", fmt.Errorf("failed to find port in vitastor-nfs output (bad vitastor-nfs version?)")
    }
    port, _ := strconv.ParseUint(match[1], 0, 16)
    state.Port = int(port)
    // Write state file
    stateJSON, _ := json.Marshal(state)
    err = os.WriteFile(stateFile, stateJSON, 0600)
    if (err != nil)
    {
        klog.Errorf("failed to write state file %v", stateFile)
        ns.stopNFS(stateFile, pidFile)
        return "", err
    }
    // Mount NFS
    _, _, err = system(
        "mount", "-t", "nfs", "127.0.0.1:/", state.Path,
        "-o", fmt.Sprintf("port=%d,mountport=%d,nfsvers=3,soft,sync,nolock,tcp", port, port),
    )
    if (err != nil)
    {
        ns.stopNFS(stateFile, pidFile)
        return "", err
    }
    return state.Path, nil
}

// Mount or check if NFS is already mounted
func (ns *NodeServer) checkStopNFS(ctxVars map[string]string)
{
    nfsHash := getNfsHash(ctxVars)
    stateFile := ns.stateDir+"vitastor-nfs-"+nfsHash+".json"
    pidFile := ns.stateDir+"vitastor-nfs-"+nfsHash+".pid"
    mountPath := ns.nfsStageDir+"/"+nfsHash
    state, err := ns.readNfsState(stateFile, true)
    if (state == nil)
    {
        return
    }
    activeNFS, err := ns.listActiveNFS()
    if (err != nil)
    {
        return
    }
    if (len(activeNFS[state.Port]) > 0)
    {
        return
    }
    // All volume mounts are detached, unmount the root mount and kill the server
    mounted, merr := ns.isNfsRootMounted(mountPath)
    if (merr != nil)
    {
        klog.Warningf("failed to list mounts while stopping NFS state %v: %v", stateFile, merr)
    }
    else if (mounted)
    {
        err = mount.CleanupMountPoint(mountPath, ns.mounter, false)
        if (err != nil)
        {
            klog.Errorf("failed to unmount %v: %v", mountPath, err)
            return
        }
    }
    ns.stopNFS(stateFile, pidFile)
}

func nfsDaemonAlive(pidFile string) bool
{
    proc, err := findByPidFile(pidFile)
    if (err != nil)
    {
        return false
    }
    return proc.Signal(syscall.Signal(0)) == nil
}

func (ns *NodeServer) restartNFS(state *NfsState, pidFile string) error
{
    klog.Warningf("restarting NFS server for FS %v at port %v", state.FsName, state.Port)
    _, _, err := system(
        "/usr/bin/vitastor-nfs", "start",
        "--pidfile", pidFile,
        "--bind", "127.0.0.1",
        "--port", fmt.Sprintf("%d", state.Port),
        "--config_path", state.ConfigPath,
        "--fs", state.FsName,
        "--pool", state.Pool,
        "--portmap", "0",
    )
    if (err != nil)
    {
        klog.Warningf("failed to restart NFS server for FS %v: %v", state.FsName, err)
    }
    return err
}

func (ns *NodeServer) isNfsRootMounted(path string) (bool, error)
{
    mounts, err := ns.mounter.List()
    if (err != nil)
    {
        return false, err
    }
    cleanPath := filepath.Clean(path)
    for _, mnt := range mounts
    {
        if (filepath.Clean(mnt.Path) == cleanPath && mnt.Device == "127.0.0.1:/" &&
            (mnt.Type == "nfs" || mnt.Type == "nfs4"))
        {
            return true, nil
        }
    }
    return false, nil
}

func (ns *NodeServer) stopNFS(stateFile, pidFile string)
{
    err := killByPidFile(pidFile)
    if (err != nil)
    {
        klog.Errorf("failed to kill process with pid from %v: %v", pidFile, err)
    }
    os.Remove(pidFile)
    os.Remove(stateFile)
}

func (ns *NodeServer) listActiveNFS() (map[int][]string, error)
{
    mounts, err := mount.ParseMountInfo("/proc/self/mountinfo")
    if (err != nil)
    {
        klog.Errorf("failed to list mounts: %v", err)
        return nil, err
    }
    return collectActiveNFS(mounts), nil
}

func collectActiveNFS(mounts []mount.MountInfo) map[int][]string
{
    activeNFS := make(map[int][]string)
    for _, mnt := range mounts
    {
        // Only count PVC subdirectory mounts, not the root staging mount. Newer
        // kernels expose the subdirectory in Source while older ones expose it
        // in Root. The staging mount may also be visible through several bind
        // aliases in the CSI container, so its mount point isn't a reliable
        // discriminator.
        if (mnt.FsType != "nfs" || !strings.HasPrefix(mnt.Source, "127.0.0.1:/") ||
            (mnt.Source == "127.0.0.1:/" && mnt.Root == "/"))
        {
            continue
        }
        // NFS-specific options, including port, are per-superblock options.
        for _, opt := range mnt.SuperOptions
        {
            if (strings.HasPrefix(opt, "port="))
            {
                port64, err := strconv.ParseUint(opt[5:], 10, 16)
                if (err == nil)
                {
                    activeNFS[int(port64)] = append(activeNFS[int(port64)], mnt.MountPoint)
                }
            }
        }
    }
    return activeNFS
}

// NodePublishVolume mounts the volume mounted to the staging path to the target path
func (ns *NodeServer) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error)
{
    klog.Infof("received node publish volume request %+v", protosanitizer.StripSecrets(req))

    ctxVars := make(map[string]string)
    err := json.Unmarshal([]byte(req.VolumeId), &ctxVars)
    if (err != nil)
    {
        return nil, status.Error(codes.Internal, "volume ID not in JSON format")
    }
    _, err = GetConnectionParams(ctxVars)
    if (err != nil)
    {
        return nil, err
    }
    volName := ctxVars["name"]

    if (ctxVars["vitastorfs"] != "")
    {
        ns.lockVolume(ctxVars["configPath"]+":fs:"+ctxVars["vitastorfs"])
        defer ns.unlockVolume(ctxVars["configPath"]+":fs:"+ctxVars["vitastorfs"])
    }
    else
    {
        ns.lockVolume(ctxVars["configPath"]+":block:"+volName)
        defer ns.unlockVolume(ctxVars["configPath"]+":block:"+volName)
    }

    stagingTargetPath := req.GetStagingTargetPath()
    targetPath := req.GetTargetPath()
    isBlock := req.GetVolumeCapability().GetBlock() != nil

    if (ctxVars["vitastorfs"] == "")
    {
        // Check that stagingTargetPath is mounted
        notmnt, err := mount.IsNotMountPoint(ns.mounter, stagingTargetPath)
        if (err != nil)
        {
            klog.Errorf("staging path %v is not mounted: %w", stagingTargetPath, err)
            return nil, fmt.Errorf("staging path %v is not mounted: %w", stagingTargetPath, err)
        }
        else if (notmnt)
        {
            klog.Errorf("staging path %v is not mounted", stagingTargetPath)
            return nil, fmt.Errorf("staging path %v is not mounted", stagingTargetPath)
        }
    }

    // Check that targetPath is not already mounted
    notmnt, err := mount.IsNotMountPoint(ns.mounter, targetPath)
    if (err != nil)
    {
        if (os.IsNotExist(err))
        {
            if (isBlock)
            {
                pathFile, err := os.OpenFile(targetPath, os.O_CREATE|os.O_RDWR, 0o600)
                if (err != nil)
                {
                    klog.Errorf("failed to create block device mount target %s with error: %v", targetPath, err)
                    return nil, err
                }
                err = pathFile.Close()
                if (err != nil)
                {
                    klog.Errorf("failed to close %s with error: %v", targetPath, err)
                    return nil, err
                }
            }
            else
            {
                err := os.MkdirAll(targetPath, 0777)
                if (err != nil)
                {
                    klog.Errorf("failed to create fs mount target %s with error: %v", targetPath, err)
                    return nil, err
                }
            }
        }
        else
        {
            return nil, err
        }
    }
    else if (!notmnt)
    {
        // Idempotent (CSI spec): the target path of the pod is already bind-mounted,
        // e.g. kubelet publishes the volume again after its own restart
        klog.Infof("target path %s is already mounted, nothing to do", targetPath)
        return &csi.NodePublishVolumeResponse{}, nil
    }

    if (ctxVars["vitastorfs"] != "")
    {
        nfspath, err := ns.mountNFS(ctxVars)
        if (err != nil)
        {
            ns.checkStopNFS(ctxVars)
            return nil, err
        }
        // volName should include prefix
        stagingTargetPath = nfspath+"/"+volName
        err = os.MkdirAll(stagingTargetPath, 0777)
        if (err != nil && !os.IsExist(err))
        {
            ns.checkStopNFS(ctxVars)
            return nil, err
        }
    }

    execArgs := []string{"--bind", stagingTargetPath, targetPath}
    if (req.GetReadonly())
    {
        execArgs = append(execArgs, "-o", "ro")
    }
    cmd := exec.Command("mount", execArgs...)
    cmd.Stderr = os.Stderr
    klog.Infof("binding volume %v (%v) from %v to %v", volName, ctxVars["configPath"], stagingTargetPath, targetPath)
    out, err := cmd.Output()
    if (err != nil)
    {
        if (ctxVars["vitastorfs"] != "")
        {
            ns.checkStopNFS(ctxVars)
        }
        return nil, fmt.Errorf("Error running mount %v: %s", strings.Join(execArgs, " "), out)
    }

    return &csi.NodePublishVolumeResponse{}, nil
}

// NodeUnpublishVolume unmounts the volume from the target path
func (ns *NodeServer) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error)
{
    klog.Infof("received node unpublish volume request %+v", protosanitizer.StripSecrets(req))

    ctxVars := make(map[string]string)
    err := json.Unmarshal([]byte(req.VolumeId), &ctxVars)
    if (err != nil)
    {
        return nil, status.Error(codes.Internal, "volume ID not in JSON format")
    }
    volName := ctxVars["name"]

    if (ctxVars["vitastorfs"] != "")
    {
        ns.lockVolume(ctxVars["configPath"]+":fs:"+ctxVars["vitastorfs"])
        defer ns.unlockVolume(ctxVars["configPath"]+":fs:"+ctxVars["vitastorfs"])
    }
    else
    {
        ns.lockVolume(ctxVars["configPath"]+":block:"+volName)
        defer ns.unlockVolume(ctxVars["configPath"]+":block:"+volName)
    }

    targetPath := req.GetTargetPath()
    devicePath, err := GetDeviceNameFromMount(targetPath)
    if (err != nil)
    {
        if (os.IsNotExist(err))
        {
            return nil, status.Error(codes.NotFound, "Target path not found")
        }
        return nil, err
    }
    if (devicePath == "")
    {
        // volume not mounted
        klog.Warningf("%s is not a mountpoint, deleting", targetPath)
        os.Remove(targetPath)
        return &csi.NodeUnpublishVolumeResponse{}, nil
    }

    // unmount
    err = mount.CleanupMountPoint(targetPath, ns.mounter, false)
    if (err != nil)
    {
        return nil, err
    }

    if (ctxVars["vitastorfs"] != "")
    {
        ns.checkStopNFS(ctxVars)
    }

    return &csi.NodeUnpublishVolumeResponse{}, nil
}

// NodeGetVolumeStats returns volume capacity statistics available for the volume
func (ns *NodeServer) NodeGetVolumeStats(ctx context.Context, req *csi.NodeGetVolumeStatsRequest) (*csi.NodeGetVolumeStatsResponse, error)
{
    return nil, status.Error(codes.Unimplemented, "")
}

// NodeExpandVolume expands the block device and, for filesystem volumes, the filesystem on the node
func (ns *NodeServer) NodeExpandVolume(ctx context.Context, req *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error)
{
    klog.Infof("received node expand volume request %+v", protosanitizer.StripSecrets(req))
    if (req == nil)
    {
        return nil, status.Error(codes.InvalidArgument, "request cannot be empty")
    }
    if (req.VolumeId == "")
    {
        return nil, status.Error(codes.InvalidArgument, "VolumeId is required")
    }

    ctxVars := make(map[string]string)
    err := json.Unmarshal([]byte(req.VolumeId), &ctxVars)
    if (err != nil)
    {
        return nil, status.Error(codes.Internal, "volume ID not in JSON format")
    }
    volName := ctxVars["name"]

    if (ctxVars["vitastorfs"] != "")
    {
        // VitastorFS CSI volumes are NFS-backed and currently don't have per-volume quotas to resize here.
        return &csi.NodeExpandVolumeResponse{CapacityBytes: req.GetCapacityRange().GetRequiredBytes()}, nil
    }

    ns.lockVolume(ctxVars["configPath"]+":block:"+volName)
    defer ns.unlockVolume(ctxVars["configPath"]+":block:"+volName)

    targetPath := req.GetStagingTargetPath()
    if (targetPath == "")
    {
        targetPath = req.GetVolumePath()
    }
    if (targetPath == "")
    {
        return nil, status.Error(codes.InvalidArgument, "VolumePath or StagingTargetPath is required")
    }

    devicePath, err := GetDeviceNameFromMount(targetPath)
    if (err != nil)
    {
        if (os.IsNotExist(err))
        {
            return nil, status.Error(codes.NotFound, "Target path not found")
        }
        return nil, err
    }
    if (devicePath == "")
    {
        return nil, status.Errorf(codes.NotFound, "%s is not a mountpoint", targetPath)
    }
    if (devicePath[0] != '/')
    {
        return nil, status.Errorf(codes.Internal, "failed to resolve device for %s: %s", targetPath, devicePath)
    }
    if (len(devicePath) < 5 || devicePath[0:5] != "/dev/")
    {
        // NodeExpandVolume may be called with the published target path. For block volumes it is
        // usually a bind mount of the staging target, so resolve one more mount layer if needed.
        var realDevicePath string
        realDevicePath, err = GetDeviceNameFromMount(devicePath)
        if (err == nil && realDevicePath != "")
        {
            devicePath = realDevicePath
        }
    }

    // All newest Vitastor driver versions (nbd, ublk and vduse) support online resize.
    // So all we need to do is just wait a bit until the device is resized by the driver.
    requiredBytes := req.GetCapacityRange().GetRequiredBytes()
    if (requiredBytes > 0)
    {
        timeout := 30
        var actualSize uint64
        var err error
        for i := 0; i < timeout && actualSize < uint64(requiredBytes); i++
        {
            actualSize, err = GetBlockDeviceSize(devicePath)
            if (err != nil)
            {
                return nil, err
            }
            time.Sleep(1 * time.Second)
        }
        if (actualSize < uint64(requiredBytes))
        {
            return nil, status.Errorf(codes.NotFound, "Failed to wait for online resize of %s to %v bytes: actual size is still %v after %v seconds",
                devicePath, requiredBytes, actualSize, timeout)
        }
    }

    isBlock := req.GetVolumeCapability().GetBlock() != nil
    if (isBlock)
    {
        return &csi.NodeExpandVolumeResponse{CapacityBytes: requiredBytes}, nil
    }

    diskMounter := &mount.SafeFormatAndMount{Interface: ns.mounter, Exec: utilexec.New()}
    fsType := req.GetVolumeCapability().GetMount().GetFsType()
    if (fsType == "")
    {
        fsType, err = diskMounter.GetDiskFormat(devicePath)
        if (err != nil)
        {
            return nil, err
        }
    }

    switch (fsType)
    {
        case "ext4":
            _, err = systemCombined("resize2fs", devicePath)
        case "xfs":
            _, err = systemCombined("xfs_growfs", targetPath)
        default:
            return nil, status.Errorf(codes.InvalidArgument, "unsupported filesystem for resize: %s", fsType)
    }
    if (err != nil)
    {
        return nil, err
    }

    return &csi.NodeExpandVolumeResponse{CapacityBytes: requiredBytes}, nil
}

// NodeGetCapabilities returns the supported capabilities of the node server
func (ns *NodeServer) NodeGetCapabilities(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error)
{
    return &csi.NodeGetCapabilitiesResponse{
        Capabilities: []*csi.NodeServiceCapability{
            &csi.NodeServiceCapability{
                Type: &csi.NodeServiceCapability_Rpc{
                    Rpc: &csi.NodeServiceCapability_RPC{
                        Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
                    },
                },
            },
            &csi.NodeServiceCapability{
                Type: &csi.NodeServiceCapability_Rpc{
                    Rpc: &csi.NodeServiceCapability_RPC{
                        Type: csi.NodeServiceCapability_RPC_EXPAND_VOLUME,
                    },
                },
            },
        },
    }, nil
}

// NodeGetInfo returns NodeGetInfoResponse for CO.
func (ns *NodeServer) NodeGetInfo(ctx context.Context, req *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error)
{
    klog.Infof("received node get info request %+v", protosanitizer.StripSecrets(req))
    return &csi.NodeGetInfoResponse{
        NodeId: ns.NodeID,
    }, nil
}
