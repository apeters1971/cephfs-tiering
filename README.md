# cephfs-tiering

`cephfs-tiering` runs on the gateway nodes that export CephFS over knfsd. It moves files between the hot pool and the cold pool. One process handles the CephFS mounts on that gateway. NFS client I/O shows up in that process because knfsd enters the local VFS. The online policy only demotes. The offline walk demotes too, and with `policy.offline.reconcile` it also promotes a file whose pool disagrees with that policy. An operator can move one file either way with `migrate`.

Two paths select files for the disk pools. Both write the same record into a shared key-value store, and the same copier publishes the object with a rename that can be rolled back if a write lands in the gap. A third path copies a file to tape and seals the inode.

## Gateways

NFS clients on the order of 10 000, 20 000, 30 000 sit above eight gateways. Each gateway has a 100GE link, mounts the CephFS filesystems, and runs `cephfs-tiering`. Those mounts reach five CephFS filesystems. Under them, one RADOS store keeps the hot tier on NVMe and the warm tier on HDD. CTA, reached over XRootD, is the cold tape tier below that store.

![NFS clients at O(4), about 10k to 30k, above eight 100GE gateways running cephfs-tiering. Five CephFS filesystems sit on a RADOS store with an NVMe hot layer and an HDD warm layer. CTA XRootD tape is the cold tier underneath.](docs/gateways.png)

## Tiers

A new file is created on the performance pool. It moves to capacity while it is still a normal file, and to archive only through the tape path. Recall writes the bytes back and restores the saved owner, mode, and ACL.

![Performance, capacity, and archive. A new file arrives from NFS. Demote and promote run between the two disk pools. Archive and recall run to and from tape.](docs/tiers.png)

| Move | What injects the file |
| --- | --- |
| Into performance | A new file is created here through NFS. |
| Performance to capacity | Close probe, offline scan, fullness, `enqueue`, or `migrate -to capacity`. |
| Capacity to performance | Offline reconcile, or `migrate -to performance`. |
| Performance or capacity to archive | `user.cephfs.tier.archive`, `policy.archive`, or `migrate -to archive`. |
| Archive to performance | `user.cephfs.tier.recall` set to `performance`, or `migrate -to performance`. |
| Archive to capacity | `user.cephfs.tier.recall` set to `capacity`, or `migrate -to capacity`. |

The online close path only demotes. Fullness only demotes. Reconcile is what moves a file from capacity back to performance when the offline policy says it belongs there. An archived file is owned by `archive.uid`:`archive.gid` with mode `000` and no ACL, so clients get `EACCES` until a recall.

**Online.** The probe watches `open` and `close` on the mount. When the last close of a file this process saw created arrives, the realtime policy decides whether to queue it. A file is queued when it is at least `min_size`, at least `policy.realtime.min_bytes`, and its extension is allowed. Extensions on `policy.hot_extensions` stay hot. `policy.cold_extensions`, when set, is the only set of extensions that may move. This path is driven by client activity: a close is the trigger, and a file that is never closed on this gateway is never seen here.

**Offline.** A timer walks the mount, about 20 seconds after the process starts and then every `policy.offline.interval`. Only the live gateway whose `node_id` sorts first runs the walk. It reads `ceph.dir.rctime` on each directory and skips a subtree whose recursive change time is unchanged since the last pass. For each regular file it applies the offline policy: the same extension rules, `policy.offline.min_bytes`, and age. A file qualifies when it has not been accessed for `access_age`, or has not been modified for `modify_age`. Zero disables that clock. `policy.offline.enabled` turns the walk on. While it is off, only the close path runs. `policy.offline.reconcile` compares each file's `ceph.file.layout.pool` with the tier that policy describes. A hot-pool file the policy wants cold is queued for demotion. A cold-pool file the policy wants hot is queued for promotion onto `hot_pool`. Promotion waits while the mount is over the fullness threshold, and it is skipped when `hot_pool` is empty. A file already on the wanted pool is left there.

**Fullness.** Both paths also watch how full the mount is. When used space reaches `policy.fullness.percent`, the size cutoff drops to `policy.fullness.min_bytes` and the walk stops requiring an old atime or mtime, so large files move before the volume returns `ENOSPC`. `percent: 0` disables that guard. The check is a `statfs` sample, taken at most every 5 seconds, on the close path and at the start of a walk.

**By hand.** `cephfs-tiering migrate -to capacity` (alias `warm`) or `-to performance` (alias `hot`) queues one file and skips the size, extension, and age rules. `-to performance` copies it onto `hot_pool`. `enqueue` is a demotion onto the capacity pool. The gateway that owns the inode claims the record; this does not have to be the machine where the command was run.

**Archive.** `archive.endpoint` is an XRootD URL. A file is copied there, under `archive.prefix` plus its path relative to `mount`, when the scan sees `user.cephfs.tier.archive`, when `migrate -to archive` (alias `cold`) is used, or when `policy.archive` matches. That policy is a combination: size, atime, mtime, path prefix, and filename prefix all have to match, and any one left at zero is not a constraint. After the upload the inode is owned by `archive.uid`:`archive.gid`, mode `000`, with no POSIX ACL. The previous uid, gid, mode, and ACL are stored in `user.cephfs.tier.*`. NFS and unprivileged CephFS clients then get `EACCES`. Writing `user.cephfs.tier.recall` as `performance` or `capacity` pulls the bytes back, restores the saved identity, and clears the request. `archive.global_tasks` is split across the live gateways and then clipped by `archive.max_tasks`.

**Backup.** `backup.enabled` runs `hpack` once per directory at `backup.level` under the mount. With `mount` set to `/cern/home`, level 2 is `/cern/home/[a-z]/<username>`. The first run is a full archive. Later runs, every `backup.interval` (default 24h), are incrementals against that full, not against the previous incremental. The SquashFS image, which inlines files below `backup.min_size`, stays in `backup.archive_dir` on the gateway. ZIP volumes go to `backup.zip_prefix` on CTA, with the tree's relative path appended. When an incremental's uncompressed bytes are more than `backup.full_ratio` times the full (default half), `hmerge` writes a new full and that becomes the base. Each tree is pinned in the same KV store to one live gateway, which keeps the local image. A gateway that has died releases its trees, and the gateway that picks one up starts a new full. `backup.max_tasks` is how many of those archives this gateway runs at once. A sealed tape file is an empty inode, so a backup of it stores that empty inode. The bytes are already on CTA.

**Dashboard.** Each gateway serves `https://<gateway>:8443` with the certificate in `dashboard.cert`. The first start creates a self-signed pair. The browser asks for `dashboard.user` and `dashboard.password`, which start as `admin` and `adminsecret`. The tiering counts, the backup totals, and both 24-hour timelines are the shared store, so every gateway's page shows the same cluster. Each gateway writes the migrations and backups it finished into that store, in 15-minute steps. Backup shows how many trees have a full archive, how many are running, and the uncompressed size of the current full and incremental images. Set `dashboard.enabled` to `false` to leave the page off.

## Layout

```
cmd/cephfs-tiering          run, status, enqueue
internal/probe              eBPF and fanotify open/close probes
internal/cluster            embedded NATS JetStream
internal/store              KV interface, memory store, NATS store
internal/agent              claim loop, heartbeats, rate share, offline scan, backup
internal/backup             per-directory hpack full, incremental, and merge
internal/policy             extension, size, age, and fullness rules
internal/scan               CephFS rctime tree walk
internal/migrate            copy, freeze, rename, rollback, crash recovery
internal/rate               cluster budget split and token bucket
internal/record             file and gateway documents
config.example.yaml
deploy/cephfs-tiering.service
```

## What happens to a new file

1. A client creates a file through NFS. knfsd calls `vfs_open` and later `filp_close` on the gateway that served the RPC.
2. The probe counts opens for regular files on the CephFS superblock (`0x00c36400`). When the last close happens for a file this process saw created, it emits the path, device, and inode.
3. The agent writes a `hot` record into the JetStream KV when the realtime policy matches. The file has to sit on the mount, outside `<mount>/.tiering`, and be at least `min_size`. A file at least `policy.realtime.min_bytes` is queued on close. An extension on the hot list stays where it is.
4. After `min_idle` (default 30s) the preferred gateway claims the record, copies it onto the cold pool, and renames the copy into place.
5. The record becomes `cold`. The path is unchanged. The inode number changes, because the rename replaces the directory entry.

`include_rewrites: false` (the default) queues only files the probe saw created, or opened while they were still empty. Set it to `true` to also queue files that were rewritten and then closed.

`probe: none` disables discovery. `enqueue` can still insert a path by hand.

## Probe

`probe: auto` loads the eBPF object and, if that fails, falls back to fanotify. `ebpf` and `fanotify` force one implementation.

The eBPF program (`internal/probe/bpf/probe.c`) attaches fentry probes to `vfs_open` and `filp_close`. It needs Linux 5.10 or newer for `bpf_d_path`, plus kernel BTF. A hash map of at most 2^20 inodes tracks the open count. A created file is one opened with `FMODE_CREATED`, or one whose size is 0 at open. On the last close of a created or written file, one event is written to a 4 MiB ring buffer. The migrator's own pid is in an ignore map, so its reads and the temp-file writes are not candidates. If the ring buffer drops an event, the probe is degraded for 30 seconds and the agent starts no new migrations.

Fanotify marks the mount with `FAN_OPEN|FAN_CLOSE` and keeps the same open accounting in userspace. It ignores threads whose TGID is this process, and it ignores paths that end in ` (deleted)`.

Before a copy, and again after the freeze, the agent asks whether the inode is still open. It checks the local probe and sends `cephfs.tiering.open.<id>` to every other live gateway (300 ms). A timeout, a parse error, or any answer other than `0` is treated as open, and the migration waits.

## Policies

`min_size` is the floor for every path. Anything smaller stays hot.

`policy.hot_extensions` never migrates, on the close path or the scanner. Names are matched by suffix, without regard to case, so `.tar.gz` matches `dump.TAR.GZ`. `policy.cold_extensions` is an allow-list when it is non-empty. An empty list allows every extension that is not hot.

`policy.realtime.min_bytes` is the close-path cutoff. A file at least that big is queued when the probe sees it close. Zero means the close path uses `min_size` and nothing higher. Files under the cutoff wait for the offline walk.

`policy.fullness` is the ENOSPC guard. When the mount is at least `percent` full, both the close path and the scanner queue files of at least `min_bytes`, and the scanner stops requiring an old atime or mtime. `percent: 0` turns the guard off. The agent samples `statfs` at most every 5 seconds. A failed sample does not trigger the guard.

`policy.offline.enabled` turns on a walk of the whole mount. The lexicographically first gateway that is currently heartbeating runs it, starting about 20 seconds after process start and then every `interval` (default 24h when enabled and the interval is omitted). The walk reads `ceph.dir.rctime` on each directory. That xattr is the newest change time anywhere under the directory, as `seconds.nanoseconds`. After a directory is listed, the value is stored in the KV under `scan.<sha256 of the path>` together with a stamp of the rules that were applied. The next pass skips a directory whose rctime and stamp are unchanged, which also skips everything beneath it. A directory whose rctime moves during the listing is left unrecorded, so the following pass visits it again. A policy edit changes the stamp, so the next pass walks from scratch. If the xattr is missing, that directory is listed every pass.

The walk has its own size and extension fields. `policy.offline.hot_extensions` is added to the shared hot list. A non-empty `policy.offline.cold_extensions` replaces the shared allow-list for the walk. `access_age` and `modify_age` are independent: a file is queued when it has not been accessed for that long, or when it has not been modified for that long. Zero disables that clock. With both zero, the name and the size are enough. A zero atime or mtime is treated as unknown and does not count as old. Durations use Go units, so 30 days is `720h`.

`policy.offline.reconcile` makes the walk correct the pool as well as select new demotions. It reads `ceph.file.layout.pool`. A missing attribute is treated as the hot pool. A pool that is neither `hot_pool` nor `cold_pool` is left alone. A file on the cold pool that the offline policy does not select is promoted. A file on the hot pool that the policy selects is demoted. While the mount is over `policy.fullness.percent`, promotions are not queued. `hot_pool` is required for a promotion. Turning reconcile on changes the scan stamp, so the next pass walks the tree again.

## Shared store

Each process embeds a NATS server and a JetStream KV bucket named `tiering`.

- `file.<dev>.<ino>` is one file. Values are JSON (`internal/record`).
- `gw.<id>` is that gateway's heartbeat, rewritten every 2 seconds.
- `scan.<sha256>` is one directory's `ceph.dir.rctime` and the policy stamp from the offline walk.

Updates that must not race use compare-and-swap on the JetStream revision. Heartbeats are unconditional puts.

With three or more `nats.peers` the bucket is created with 3 replicas. A quorum of those nodes has to be up before the bucket can be created; the open retries for 30 seconds and then the process exits. One or two peers use a single replica, so that deployment does not survive a gateway loss. A cluster is formed only when `cluster_advertise` is set and at least two peers are listed. The peers list includes this node; its own address is not added as a route.

`status` and `enqueue` dial the local client port and bind the existing bucket. They do not start a second server. If `nats.listen` is `0.0.0.0` or `::`, those commands dial `127.0.0.1`.

### File states

| State | Meaning |
| --- | --- |
| `hot` | Waiting to move onto the cold pool. `not_before` holds a retry backoff. |
| `promote` | Waiting to move onto the hot pool. A manual `migrate -to hot` uses this. |
| `claimed` | A gateway owns it and holds a lease. |
| `migrating` | Freeze finished; the rename is in progress. `frozen_size` and `frozen_mtime` are the snapshot. |
| `cold` | The path now names the cold-pool file. `inode` is the new inode. |
| `promoted` | The path now names the hot-pool file after a manual promotion. |
| `skipped` | Not a regular file, below `min_size`, or the temp directory is on another volume. |
| `error` | `max_attempts` (default 8) exhausted, or recovery found the source gone. |

`fence` is a random name used for this attempt's temp and hold files. `owner` and `lease_until` are set while the attempt is running. `seen` is the last time a probe event or enqueue touched the record.

## Who migrates which file

Live gateways are the heartbeats younger than 6 seconds. The preferred owner is `inode %` the sorted list of those ids. Any other live gateway may claim the file once it has been waiting for `orphan_after` (default 15s). A gateway that stops heartbeating disappears from the list, and its files become claimable by the rest.

A claim is one compare-and-swap that sets `claimed`, a new fence, the owner, and a lease of `lock_ttl` (default 30s). The lease is extended during the copy whenever a third of the TTL has elapsed. `gateway.max_tasks` (default 2) is how many claims this process runs at once. The pending queue holds at most 100,000 keys; a sweep every 5 seconds puts `hot` records back on it.

`ErrBusy`, `ErrOpen`, and cancellation retry after 2 seconds and do not increment `attempts`. `ErrUnstable` and `ErrRaced` do increment `attempts` and use the same backoff as other failures: `(attempts+1) * 10s`, at least 2 seconds and at most 5 minutes.

## The swap

An advisory lock is the lease between migrators. It is not the write barrier. knfsd does not apply `flock` to an ordinary NFS `WRITE`, and a lock on one gateway does not stop a writer on another. The immutable flag does stop writers on every CephFS client, including descriptors that are already open. It also rejects `rename` and `unlink`, so it is held only while size and mtime settle.

`migrate.Do` does the following:

1. Take `flock(LOCK_EX|LOCK_NB)` on the source. `EWOULDBLOCK` means another migrator has it. If the filesystem does not support the lock, the attempt fails closed.
2. Copy to `<temp_dir>/<fence>.tmp` in 128 KiB chunks, paced by this node's byte budget. `ceph.file.layout.pool` is set to `cold_pool` before the first byte, because a CephFS layout cannot change after data exists. Startup also sets `ceph.dir.layout.pool` on the temp directory.
3. Hardlink the source to `<hold_dir>/<fence>.hold`. The extra link keeps the original inode alive across the rename, which is what makes a rollback possible. The link count is 2 until the hold is removed.
4. Set the immutable flag and wait `stable_window` (default 2s), up to 3 times, until two stats agree on inode, size, and mtime. If the file changed during the first copy, recopy under the freeze. The lease record is then stored as `migrating` with the frozen size and mtime.
5. Clear the flag. Stat again, and re-read the KV record. If the file moved, or the fence, owner, or lease was lost, stop before the rename.
6. `rename` the temp file onto the path. Both names are on the same mount point. Readers see either the old inode or the complete cold file. Linux returns `EXDEV` across two mount points of the same CephFS, so a letter bind mount is rewritten onto the CephFS mount before this step.
7. Stat the hold link. If size, mtime, or inode differ from the frozen snapshot, a write landed after the flag was cleared: `rename` the hold back over the path and retry. If that restore fails, the hold file is kept and the error is `ErrRollback`.
8. On a match, store `cold` (owner cleared, fence still set), remove the hold, sync the parent directory, then clear the fence. If the fence-clear compare-and-swap fails, the file is already cold and the call still succeeds; a later sweep drops a leftover hold.

A client that still has the pre-rename NFSv3 filehandle cached receives `ESTALE` and looks the name up again. That is a visible error, not a torn file.

Writers are blocked only during the freeze, plus a recopy if one is needed. They are not blocked during the first copy. If the process dies while the flag is set, writers stay blocked until `lock_ttl` expires. The next sweep calls `migrate.Recover`, which clears the flag. If the hold link shows the original and the path inode has changed, recovery renames the hold back. If the swap completed and the snapshot matches, the record is marked `cold`. Otherwise it returns to `hot` and the temp and hold files are removed.

A write that arrives after the hold has been observed to match, and before it is unlinked, can still be lost. That window is one stat and one unlink, and the open check above is what keeps it empty when every gateway answers. A same-length overwrite that does not change mtime is not detected. CephFS and NFS normally update mtime. Size and mtime are the check; there is no content hash.

The mechanism that would remove the inode change and the rollback window is an MDS layout swap that keeps the inode, the way `lfs migrate` does on Lustre. CephFS userspace cannot do that today.

## Rate

Two numbers are configured per gateway, and two for the cluster. `0` on any rate means unlimited. `gateway.max_tasks: 0` is rewritten to 2; a rate of 0 is the way to pause a dimension.

| Key | Scope |
| --- | --- |
| `gateway.max_tasks` | Concurrent migrations on this node. |
| `gateway.max_bytes_per_sec` | This node's byte cap. |
| `gateway.max_files_per_sec` | This node's file cap. One token is taken at the start of each migration. |
| `global.max_bytes_per_sec` | Cluster byte budget. |
| `global.max_files_per_sec` | Cluster file budget. |

Every gateway heartbeats the caps it was configured with and whether it has queued or active work. The budget that is actually used is the smallest non-zero global value advertised by any live gateway, so a stale high number cannot outrun the rest. That budget is split evenly across gateways whose heartbeat says they have work, then clipped by each node's local cap. Budget a clipped node cannot use is given to nodes that still have room. Remainder units go to the earlier ids, so every gateway computes the same share. When nobody has work, the split is across every live gateway, so a new file can start at a fair rate before the next heartbeat. The global rate is not divided by `max_tasks`.

The byte limiter is a token bucket with one second of burst. The file limiter is the same shape and is waited on once per migration.

## Configuration

One process handles one gateway. `mount` is the tree knfsd exports and hpack walks. When that tree is several CephFS filesystems joined by `a`–`z` bind mounts, list the real CephFS mount points in `mounts`. The offline walk and the rename run on those mount points, and fullness is a `statfs` of the filesystem that holds the file. A path that arrives through a letter bind is rewritten onto the CephFS mount before the rename, because `rename` cannot cross mount points. Every file under those mounts is in scope, except `<mount>/.tiering`. A gateway that does not share this export is another process with its own `node_id` and NATS ports. List both in `nats.peers` if they should share one bucket. They then count as two gateways for the rate split.

`temp_dir` and `hold_dir` apply only when `mounts` is omitted. They must be directories on `mount` and default to `<mount>/.tiering/tmp` and `<mount>/.tiering/hold`. With `mounts`, each CephFS gets `<mount>/.tiering/tmp` and `<mount>/.tiering/hold`; a single temp directory cannot serve all five. The process creates each `.tiering` directory and puts an empty `.nobackup` file in it, so HPACK skips that tree. The backup image directory gets the same marker at its top level. `node_id` matches `[A-Za-z0-9_-]+`. `${hostname}` in `node_id` or `nats.cluster_advertise` is replaced with this machine's short name, the part before the first dot, so one file is used on every gateway. `nats.cluster_advertise` is `host:port` where the other gateways dial this node's cluster route. `nats.peers` lists every gateway, including this one, as `nats://host:6222`. `nats.listen` and `nats.port` are the local client address. Give every gateway the same `global` numbers. The smallest non-zero value wins. A byte or file rate of `0` means unlimited.

This file is the same on every gateway. `${hostname}` becomes that machine's short name when the process starts. The same text is in `config.example.yaml`.

```yaml
# One process per gateway.
# The RPM installs this file as /etc/cephfs-tiering/config.yaml.
# Edit node_id, mount, cold_pool, and nats.peers before enabling the service.

node_id: ${hostname}
# The tree knfsd exports. hpack walks this path.
mount: /cern/home
# CephFS mount points behind the a-z bind mounts. Each gets .tiering/tmp and
# .tiering/hold. rename cannot cross from a letter bind onto another mount.
mounts:
  - /dhome00
  - /dhome01
  - /dhome02
  - /dhome03
  - /dhome04
# Used by `migrate -to hot`. The automatic policies do not read this.
hot_pool: cephfs_data
cold_pool: cephfs_data_cold

# auto tries the eBPF object and falls back to fanotify.
# ebpf | fanotify | none
probe: auto
probe_object: /usr/libexec/cephfs-tiering/probe.bpf.o

# false: only files this process saw created. true: also rewrites.
include_rewrites: false

# Floor for every path. A file smaller than this stays hot.
min_size: 1048576

# hot_extensions never migrate. An empty cold_extensions list allows every
# other extension. realtime.min_bytes queues a file as soon as it closes.
# fullness lowers that cutoff while the mount is at least percent full.
# offline walks the mount. It stores each directory's ceph.dir.rctime and
# skips a subtree that has not changed. access_age and modify_age are
# independent: either clock being old enough qualifies the file. Zero
# disables that clock. Durations use Go's units (720h is 30 days).
policy:
  hot_extensions: [".tmp", ".swp", ".lock", ".partial"]
  cold_extensions: []
  realtime:
    min_bytes: 104857600
  fullness:
    percent: 90
    min_bytes: 1048576
  offline:
    enabled: false
    interval: 24h
    min_bytes: 1048576
    access_age: 720h
    modify_age: 2160h
    hot_extensions: []
    cold_extensions: []
    # Move a file back when its layout pool disagrees with this policy.
    reconcile: false
  # Tape. Every set constraint must match. Zero and empty match anything,
  # and with nothing set only the xattr or the CLI queues a file.
  archive:
    enabled: false
    min_bytes: 1048576
    access_age: 2160h
    modify_age: 2160h
    prefixes: []
    names: []

# XRootD tape. uid/gid own a sealed file (mode 000, no ACL).
# global_tasks is split across live gateways; 0 uses max_tasks on each.
archive:
  endpoint: root://xrootd.example:1094
  prefix: /tape/cephfs
  uid: 4711
  gid: 4711
  max_tasks: 2
  global_tasks: 4
  bin: xrdcp

# One hpack archive per directory at this depth under the mount.
# Level 2 is /cern/home/<letter>/<user>.
# Images stay on this gateway. ZIP volumes go to CTA. Incrementals
# reference the current full. full_ratio merges a new full when the
# incremental is larger than that fraction of the full.
backup:
  enabled: false
  level: 2
  interval: 24h
  full_ratio: 0.5
  max_tasks: 1
  bin: hpack
  merge_bin: hmerge
  archive_dir: /var/lib/cephfs-tiering/backup
  zip_prefix: root://xrootd.example:1094//tape/hpack
  min_size: 1048576

# HTTPS dashboard on this gateway. A missing enabled field also starts it.
# The first start writes a self-signed certificate. Replace the password
# before the port is reachable beyond the gateway.
dashboard:
  enabled: true
  listen: ":8443"
  user: admin
  password: adminsecret
  cert: /var/lib/cephfs-tiering/dashboard.crt
  key: /var/lib/cephfs-tiering/dashboard.key

# Wait this long after the file was last seen before claiming it.
min_idle: 30s
# Size and mtime must stay unchanged for this long while the file is immutable.
stable_window: 2s
# Lease on a claimed file. A dead migrator is recovered after this.
lock_ttl: 30s
# Another gateway may claim a file the preferred owner has left this long.
orphan_after: 15s
max_attempts: 8

# This node's caps. 0 on a rate is unlimited. max_tasks 0 becomes 2.
gateway:
  max_tasks: 2
  max_bytes_per_sec: 104857600
  max_files_per_sec: 20

# Cluster budget, split across live gateways that have work.
# Every gateway should advertise the same numbers. The smallest non-zero wins.
global:
  max_bytes_per_sec: 209715200
  max_files_per_sec: 40

nats:
  listen: 127.0.0.1
  port: 4222
  cluster_name: cephfs-tiering
  # host:port the other gateways dial for THIS node's cluster route.
  # ${hostname} is filled on each gateway, so this file is the same everywhere.
  cluster_advertise: ${hostname}.cern.ch:6222
  store_dir: /var/lib/cephfs-tiering/jetstream
  # Every gateway, including this one, on the cluster (route) port.
  peers:
    - nats://cern-nfs-stateless-01.cern.ch:6222
    - nats://cern-nfs-stateless-02.cern.ch:6222
    - nats://cern-nfs-stateless-03.cern.ch:6222
    - nats://cern-nfs-stateless-04.cern.ch:6222
    - nats://cern-nfs-stateless-05.cern.ch:6222
    - nats://cern-nfs-stateless-06.cern.ch:6222
    - nats://cern-nfs-stateless-07.cern.ch:6222
    - nats://cern-nfs-stateless-08.cern.ch:6222
```

## Build and run

The agent is Go. Tests do not need Linux:

```
go test ./...
go build -o bin/cephfs-tiering ./cmd/cephfs-tiering
```

The eBPF object is built on Linux. That machine needs `clang`, `bpftool`, libbpf headers, and `/sys/kernel/btf/vmlinux`. `x86_64` and `aarch64` are the supported architectures.

```
make bpf
```

## RPM

The GitHub workflow `.github/workflows/rpm.yml` builds an EL9 RPM on each push to `main`, on tags `v*`, and on pull requests. It compiles the agent and the eBPF object inside Rocky Linux 9, for `x86_64` and `aarch64`, and uploads the packages as artifacts. A tag also attaches them to the GitHub release.

On a Linux host with `rpmbuild`, `clang`, `bpftool`, Go 1.27, and kernel BTF:

```
make rpm
```

The RPM installs:

| Path | What |
| --- | --- |
| `/usr/bin/cephfs-tiering` | agent |
| `/usr/libexec/cephfs-tiering/probe.bpf.o` | eBPF probe |
| `/usr/lib/systemd/system/cephfs-tiering.service` | systemd unit |
| `/etc/cephfs-tiering/config.yaml` | config, not replaced on upgrade |

The package reloads systemd and does not enable the service. The shipped config is the example: edit it, then start the agent.

```
systemctl enable --now cephfs-tiering
```

The unit runs as root. Root covers the probe, the immutable ioctl, and the Ceph layout xattrs. The same operations need `CAP_SYS_ADMIN`, `CAP_BPF`, `CAP_PERFMON`, `CAP_LINUX_IMMUTABLE`, `CAP_FOWNER`, and `CAP_DAC_OVERRIDE` if the unit is later run as a non-root user.

```
cephfs-tiering run -c /etc/cephfs-tiering/config.yaml
cephfs-tiering status -c /etc/cephfs-tiering/config.yaml
cephfs-tiering migrate -c /etc/cephfs-tiering/config.yaml -to capacity /cern/home/a/username/file
cephfs-tiering migrate -c /etc/cephfs-tiering/config.yaml -to performance /cern/home/a/username/file
cephfs-tiering migrate -c /etc/cephfs-tiering/config.yaml -to archive /cern/home/a/username/file
```

`run` stops on `SIGINT` and `SIGTERM`. `status` prints live gateways and a count of records in each state. `migrate` queues one regular file under `mount`. `-to capacity` (alias `warm`) demotes it onto `cold_pool`. `-to performance` (alias `hot`) promotes it and requires `hot_pool`. `-to archive` (alias `cold`) copies it to the XRootD endpoint. A file already on tape is pulled back when the target is `performance` or `capacity`. A file that is already claimed is left alone. `enqueue` demotes onto the capacity pool. The same requests can be queued by writing `user.cephfs.tier.archive` or `user.cephfs.tier.recall`; the scan clears them after the move.
