# cephfs-tiering

`cephfs-tiering` runs on the gateway nodes that export a CephFS filesystem over knfsd. Each gateway watches files that were created (and then closed) on the local mount, records them in a shared key-value store, and copies them from the hot pool onto a cold pool. The copy is published with a rename that can be rolled back if a write lands in the gap.

The service only demotes. There is no promotion path back to the hot pool.

One process runs on every gateway. NFS client I/O shows up in that process because knfsd enters the local VFS.

## Layout

```
cmd/cephfs-tiering          run, status, enqueue
internal/probe              eBPF and fanotify open/close probes
internal/cluster            embedded NATS JetStream
internal/store              KV interface, memory store, NATS store
internal/agent              claim loop, heartbeats, rate share, offline scan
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
| `hot` | Closed and waiting. `not_before` holds a retry backoff. |
| `claimed` | A gateway owns it and holds a lease. |
| `migrating` | Freeze finished; the rename is in progress. `frozen_size` and `frozen_mtime` are the snapshot. |
| `cold` | The path now names the cold-pool file. `inode` is the new inode. |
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
6. `rename` the temp file onto the path. Both names are on the same CephFS mount. Readers see either the old inode or the complete cold file.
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

`config.example.yaml` is a three-gateway example. `temp_dir` and `hold_dir` must be directories on `mount`; they default to `<mount>/.tiering/tmp` and `<mount>/.tiering/hold`. `node_id` is `[A-Za-z0-9_-]+`.

`nats.cluster_advertise` is `host:port` where the other gateways dial this node's cluster route. `nats.peers` lists every gateway, including this one, as `nats://host:6222`. `nats.listen` and `nats.port` are the local client address (default `127.0.0.1:4222`). JetStream files live in `nats.store_dir` (default `/var/lib/cephfs-tiering/jetstream`).

Give every gateway the same `global` numbers. The smallest non-zero value wins.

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
cephfs-tiering enqueue -c /etc/cephfs-tiering/config.yaml /mnt/cephfs/path
```

`run` stops on `SIGINT` and `SIGTERM`. `status` prints live gateways and a count of records in each state. `enqueue` stats a regular file and creates its `hot` record; it fails if that key already exists.
