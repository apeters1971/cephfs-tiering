# cephfs-tiering

`cephfs-tiering` runs on the gateway nodes that export CephFS over knfsd. It moves files between the hot, warm, and cold pools. One process runs on each gateway and handles every CephFS mounted there. NFS client I/O shows up in that process because knfsd enters the local VFS.

Files are selected in two ways. A probe sees each file close, and a periodic walk applies age and size rules to the whole tree. Both write the same record into a key-value store shared by all gateways. One gateway claims the record and moves the file. Between the two disk pools the move is a copy followed by a rename, which is rolled back if a write lands in the gap. To tape the move is an upload followed by sealing the inode. An operator can also move a single file with `migrate`. Optionally, the same daemon schedules per-user HPACK backups and serves a dashboard.

## Gateways

Several thousand NFS clients can connect to the gateways. There are eight, each with a 100GE link, and each runs `cephfs-tiering`. Every gateway mounts the five CephFS filesystems at `/dhome00` to `/dhome04` and exports `/cern/home`, whose `a` to `z` directories are bind mounts into those five. One RADOS store sits under the filesystems and keeps the hot tier on NVMe and the warm tier on HDD. CTA, reached over XRootD, is the cold tape tier below that store.

![Several thousand NFS clients above eight 100GE gateways running cephfs-tiering. Five CephFS filesystems sit on a RADOS store with an NVMe hot layer and an HDD warm layer. CTA XRootD tape is the cold tier underneath.](docs/gateways.png)

## Tiers

Each tier has three names: a temperature, a role used by `migrate` and the recall xattr, and the config key or service that holds the data.

| Temperature | Role | Where the bytes are |
| --- | --- | --- |
| hot | performance | `hot_pool`, NVMe |
| warm | capacity | `cold_pool`, HDD |
| cold | archive | `archive.endpoint`, CTA tape |

`cold_pool` is the warm disk pool. The key keeps its name for compatibility. "Demote" below means hot to warm, and "promote" means warm to hot.

One CephFS uses `hot_pool` and `cold_pool` as the pool names. Several filesystems each have their own. In the default layout, `/dhome00` uses hot pool `dhome00_data` and warm pool `dhome00_data_cold`, and the same pattern follows for `dhome01` through `dhome04`. `cold_pool: none` (or `disabled`) turns those default warm pools off. A mount written as `{path: /dhome02, cold_pool: none}` disables just that one, and `cold_pool: dhome02_hdd` names a different warm pool. While a filesystem's warm pool is disabled, the close path, the fullness guard, and the offline policy do not queue a move onto it. `enqueue` and `migrate -to capacity` are rejected for that filesystem, and so is a recall onto capacity.

A new file is created on the performance pool. It moves to capacity while it is still a normal file, and to archive only through the tape path. Recall builds a new file on the target pool and renames it over the sealed stub, then restores the saved owner, mode, and ACL.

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

**Online.** The probe watches `open` and `close` on every configured CephFS. When the last close of a file this process saw created arrives, the realtime policy decides whether to queue it. A file is queued when it is at least `min_size`, at least `policy.realtime.min_bytes`, and its extension is allowed. Extensions on `policy.hot_extensions` stay hot. `policy.cold_extensions`, when set, is the only set of extensions that may move. This path is driven by client activity: a close is the trigger, and a file that is never closed on this gateway is never seen here.

**Offline.** A timer walks each CephFS mount, about 20 seconds after the process starts and then every `policy.offline.interval`. Only the live gateway whose `node_id` sorts first runs the walk. It reads `ceph.dir.rctime` on each directory and skips a subtree whose recursive change time is unchanged since the last pass. For each regular file it applies the offline policy: the same extension rules, `policy.offline.min_bytes`, and age. A file qualifies when it has not been accessed for `access_age`, or has not been modified for `modify_age`. Zero disables that clock. `policy.offline.enabled` turns the walk on. While it is off, only the close path runs. `policy.offline.reconcile` compares each file's `ceph.file.layout.pool` with the tier that policy describes. A hot-pool file the policy selects is queued for demotion onto that filesystem's warm pool. A warm-pool file the policy no longer selects is queued for promotion onto its hot pool. Promotion waits while that filesystem is over the fullness threshold, and it is skipped when the hot pool is not configured. A demotion is not queued when the warm pool is disabled. A file already on the wanted pool is left there.

**Fullness.** Both paths also watch how full the filesystem holding the file is. When used space reaches `policy.fullness.percent`, the size cutoff drops to `policy.fullness.min_bytes` and the walk stops requiring an old atime or mtime, so large files move before the volume returns `ENOSPC`. `percent: 0` disables that guard. The check is a `statfs` sample, taken at most every 5 seconds, on the close path and at the start of a walk.

**By hand.** `cephfs-tiering migrate -to capacity` (alias `warm`) or `-to performance` (alias `hot`) queues one file and skips the size, extension, and age rules. `-to performance` copies it onto `hot_pool`. `enqueue` is a demotion onto the capacity pool. The gateway that owns the inode claims the record; this does not have to be the machine where the command was run.

**Archive.** `archive.endpoint` is an XRootD URL. A file is copied there when the scan sees `user.cephfs.tier.archive`, when `migrate -to archive` (alias `cold`) is used, or when `policy.archive` matches. The tape name is `archive.prefix` plus the path relative to the CephFS mount that holds it. With `mounts`, the mount's base name comes first (`/dhome03/a/alice/f` becomes `<prefix>/dhome03/a/alice/f`), so the mount base names must be distinct. The URL actually used is stored in `trusted.cephfs.tier.remote`, and a recall reads it from there. A stored URL that is not under `archive.endpoint` is ignored. When `archive.token` is set, both the copy to tape and the recall append `?authz=<token>` to that URL for `xrdcp`. The token stays in the config and is not written onto the file. That policy is a combination: size, atime, mtime, path prefix, and filename prefix all have to match, and any one left at zero is not a constraint.

The seal takes the `flock` and refuses a file that any gateway has open. The upload runs `xrdcp --cksum <archive.checksum>:source` (default `adler32`), so the tape copy is verified end to end; `checksum: none` turns that off. The unit and the `xrdcp` process set `HOME=/root` and `XrdSecSSSKT=/root/.xrd/sss.keytab`. `XrdSecPROTOCOL` is left unset, so the client follows the server order. The keytab must be owned by root and mode `0400` or `0600`. If the file's inode, size, or mtime changed during the upload, the attempt is retried. Otherwise the inode is given to `archive.uid`:`archive.gid` with mode `000` and no POSIX ACL, and only then are the previous uid, gid, mode, ACL, size, atime, and mtime stored in `trusted.cephfs.tier.*`. That namespace is readable and writable by root alone, so the file owner cannot choose the identity a recall restores. The open check and the stat are repeated after that. A change at that point restores the owner and drops the saved xattrs, and the file stays on disk. Only then is the file truncated to size 0. NFS and unprivileged CephFS clients get `EACCES` from then on. A writer that already holds a descriptor and writes between the last check and the truncate loses that write. The window is one stat and one truncate long.

Writing `user.cephfs.tier.recall` as `performance` or `capacity` pulls the bytes back, restores the saved identity and times, and clears the request. The replacement is a new empty file: its pool is set before any byte is written, the tape copy is downloaded into it, and it is renamed over the stub. The stub itself is left unchanged until that rename. The saved identity is trusted only on an inode that is owned by `archive.uid`:`archive.gid` with mode `000`, which only the seal produces. Attributes from an earlier attempt on any other file are discarded. `archive.global_tasks` is split across the live gateways and then clipped by `archive.max_tasks`.

**Backup.** `backup.enabled` runs `hpack` once per directory at `backup.level` under `mount`. With `mount` set to `/cern/home`, level 2 is `/cern/home/[a-z]/<username>`. The first run is a full archive. Later runs, every `backup.interval` (default 24h), are incrementals against that full. `backup.keep` (default 30) is how many of those incrementals are retained, and the oldest is deleted after that. The SquashFS image, which inlines files below `backup.min_size`, stays in `backup.archive_dir`. It is not copied to the ZIP location. That location may be a directory on a gateway's local disk, a directory on a CephFS mount when it already contains an empty `.nobackup` file, or a `root://` or `s3://` prefix. hpack skips a directory with that file, and the agent does not migrate anything under it. The mount itself is not accepted. Every gateway uses the same location, because the next run reads the image from there. A `root://` or `s3://` prefix is passed to `hpack` and `hmerge` with `--remote`, and the tree's relative path is appended to it. `hpack` stages the image locally and uploads it to that prefix. The ZIP prefix stays `backup.zip_prefix`. ZIP volumes go to `backup.zip_prefix` on CTA, with the tree's relative path appended. `hpack` receives `--volume-size` from `backup.volume_size`, which defaults to 10G. When `backup.token` is set, `hpack` and `hmerge` receive it as `--authz`, and they append `?authz=<token>` to each remote ZIP URL. The token stays in the config and is not written into `archive.json`. When an incremental's SquashFS image plus its uncompressed ZIP payload is more than `backup.full_ratio` times that same size of the full (default a fifth, 0.2), `hmerge` writes a new full and that incremental is not retained. Older incrementals still name the previous full, so that full stays until the last of them is deleted. Each pass hashes the tree across the gateways that are heartbeating, and that gateway runs it. The choice is made again on the next pass, so a tree does not stay with the gateway that wrote the image. A lease in the KV record stops a second gateway from starting the same tree while the first is still running. About every 30 seconds that gateway stores the latest line from `hpack` or `hmerge`. When the ZIP prefix is a `root://` URL, it also runs `xrdfs ls` and `xrdfs stat` once a minute and shows how many ZIP volumes are there and their total size. The dashboard shows that status with how long the tree has been running. The full and incremental names are kept, and the next gateway continues them from `backup.archive_dir`. A failed `hpack` or `hmerge` deletes the directory it just created. A directory left behind when the process is killed is removed on the next pass after that lease expires. Only directories named like an archive, and not named as a retained full or incremental, are removed. On a `root://` archive or ZIP prefix those names are removed with `xrdfs`, and so is an image a finished merge no longer references. `backup.max_tasks` is how many of those archives this gateway runs at once. A sealed tape file is an empty inode, so a backup of it stores that empty inode. The bytes are already on CTA.

**Pause.** Tier transitions and backup can be paused without editing the file. The dashboard on any gateway, or `cephfs-tiering pause -tier` and `pause -backup`, writes one document into the same KV store. Every gateway reads it, and every dashboard shows the same switches, including which gateway last changed each one. `resume` clears a switch. A missing document means nothing is paused, so the YAML flags stay in force. Pausing tier transitions stops new automatic work: the close path, the offline walk, reconcile, the fullness guard, and `policy.archive`. Recalls, `migrate`, `enqueue`, and a `user.cephfs.tier.archive` xattr still run. A copy that has already started finishes, and files already queued wait until the pause is cleared. Pausing backup stops scheduling new trees. An `hpack` or `hmerge` that has started finishes. `backup.enabled` and the policy flags are unchanged; the pause is only an overlay.

**Dashboard.** Each gateway serves `https://<gateway>:8443` with the certificate in `dashboard.cert`. The first start creates a self-signed pair. The browser asks for `dashboard.user` and `dashboard.password`, which start as `admin` and `adminsecret`. The tiering counts, the live gateway-to-CephFS architecture diagram, the backup totals, both 24-hour timelines, and the pause switches come from the shared store, so every gateway's page shows the same cluster. The header shows the version of the binary serving that page. The RPM build stamps it from the package version and release; a local build shows `dev`. Migrations and recalls are counted separately, with their bytes separate, including on each filesystem. Files still waiting are also split by the tier change: hot to warm, warm to hot, disk to tape, tape to hot, and tape to warm. The 24-hour tiering chart draws migration, recall, failed migration, and failed recall in different colours. The backup chart draws full, incremental, and merge archives, and draws a backup that did not finish in red. A live recall animates from tape back toward the gateway and is labelled recall. Startup retries the history read while JetStream is electing a stream leader, and the agent still starts if that read fails. The same page shows the configuration this gateway loaded: the hot and warm pool on each CephFS, the disk and tape policies, backup, and the rate limits. That view is read only. Passwords, the tape token, and the backup token are left out. Each gateway writes the migrations and backups it finished into that store, in 15-minute steps. Backup shows how many trees have a full archive, how many are running, the logical size of those trees from `ceph.dir.rbytes`, and the stored size from `sizes.compressed_bytes` in each `archive.json`. It also shows how many regular files those archives contain: `files.inlined` stay in the SquashFS image, and `files.truncated` are the files whose payload is in the ZIP. The ratio is stored size to logical size, such as 1:3.5. Full payload is `sizes.uncompressed_bytes`, the uncompressed bytes hpack put in ZIP, which is not the tree size and not the compressed archive. The page also shows the uncompressed ZIP size of the current full. Incremental size is the sum of the retained incrementals, each one the SquashFS image plus the ZIP payload, because files below `backup.min_size` are stored in `archive.sqsh` and add nothing to the ZIP counter. A later pass records that image size for an incremental that was written before the field existed. The retention map has the kept days on the horizontal axis and one row per tree. A full, an incremental, and a failed attempt are drawn in different colours. It counts trees that still have no full archive, and trees that are due for an incremental or waiting to retry one. The same page lists every tree whose last attempt failed, with that error. A success clears the error. The backup token is removed from the stored message. Set `dashboard.enabled` to `false` to leave the page off.

## Layout

```
cmd/cephfs-tiering          run, status, pause, resume, enqueue, migrate
internal/config             YAML, defaults, ${hostname}, validation
internal/control            cluster pause for tier transitions and backup
internal/probe              eBPF and fanotify open/close probes
internal/cluster            embedded NATS JetStream
internal/store              KV interface, memory store, NATS store
internal/membership         gateway heartbeats
internal/agent              claim loop, rate share, offline scan, backup scheduling
internal/volume             map a bind-mount path onto its CephFS mount
internal/fsys               filesystem operations, and an in-memory fake for tests
internal/policy             extension, size, age, and fullness rules
internal/scan               CephFS rctime tree walk
internal/migrate            copy, metadata, rename, rollback, crash recovery
internal/archive            XRootD upload, seal, and recall
internal/manual             records queued by the migrate command
internal/backup             per-directory hpack full, incremental, and merge
internal/dash               HTTPS dashboard
internal/rate               cluster budget split and token bucket
internal/record             file and gateway documents
config.example.yaml
deploy/cephfs-tiering.service
packaging/                  RPM spec and build script
```

## What happens to a new file

1. A client creates a file through NFS. knfsd calls `vfs_open` and later `filp_close` on the gateway that served the RPC.
2. The probe counts opens for regular files on the CephFS superblock (`0x00c36400`). When the last close happens for a file this process saw created, it emits the path, device, and inode.
3. A path seen through a letter bind such as `/cern/home/a/...` is rewritten onto its CephFS mount, for example `/dhome00/a/...`. The agent writes a `hot` record into the JetStream KV when the realtime policy matches. The file has to sit on a configured CephFS, outside that filesystem's `.tiering` directory, and be at least `min_size`. A file at least `policy.realtime.min_bytes` is queued on close. An extension on the hot list stays where it is.
4. After `min_idle` (default 30s) the preferred gateway claims the record, copies it onto that filesystem's warm pool, and renames the copy into place. A disabled warm pool leaves the file where it is.
5. The record becomes `cold`. The path is unchanged. The inode number changes, because the rename replaces the directory entry.

`include_rewrites: false` (the default) queues only files the probe saw created, or opened while they were still empty. Set it to `true` to also queue files that were rewritten and then closed.

`probe: none` disables discovery. `enqueue` can still insert a path by hand.

## Probe

`probe: auto` loads the eBPF object and, if that fails, falls back to fanotify. `ebpf` and `fanotify` force one implementation.

The eBPF program (`internal/probe/bpf/probe.c`) attaches fentry probes to `vfs_open` and `filp_close`. It needs Linux 5.10 or newer for `bpf_d_path`, plus kernel BTF. It keeps files whose superblock is one of the configured CephFS devices, up to eight, so opens through a letter bind mount are seen too. An object built before multi-mount support watches only one device; rebuild it with `make bpf` when `mounts` lists more than one. A hash map of at most 2^20 inodes tracks the open count. A created file is one opened with `FMODE_CREATED`, or one whose size is 0 at open. On the last close of a created or written file, one event is written to a 4 MiB ring buffer. The migrator's own pid is in an ignore map, so its reads and the temp-file writes are not candidates. If the ring buffer drops an event, the probe is degraded for 30 seconds and the agent starts no new migrations.

Fanotify puts a filesystem mark (`FAN_MARK_FILESYSTEM`) with `FAN_OPEN|FAN_CLOSE` on each CephFS, which also covers its bind mounts, and keeps the same open accounting in userspace. If the kernel refuses that mark, it falls back to a mount mark, which works only for a single mount. It ignores threads whose TGID is this process, and it ignores paths that end in ` (deleted)`.

Before a copy, after the size has settled, and once more just before the rename or the tape truncate, the agent asks whether the inode is still open. It checks the local probe and sends `<vol> <ino>` on `cephfs.tiering.isopen.<id>` to every other live gateway (300 ms). `<vol>` is the position of the CephFS in `mounts`, because device numbers for the same CephFS can differ from gateway to gateway; each gateway maps the index to its own device number. A timeout, a parse error, an unknown volume, or any answer other than `0` is treated as open, and the migration waits. Gateways on a release that used `cephfs.tiering.open.<id>` do not answer on the new subject, so during a rolling upgrade migrations pause until every gateway runs the same version.

The eBPF map is keyed by the kernel's `s_dev`, and `stat` reports a differently encoded `st_dev` once a minor number reaches 256. The probe converts between the two encodings, so its device numbers match `stat`.

## Policies

`min_size` is the floor for every path. Anything smaller stays hot.

`policy.hot_extensions` never migrates, on the close path or the scanner. Names are matched by suffix, without regard to case, so `.tar.gz` matches `dump.TAR.GZ`. `policy.cold_extensions` is an allow-list when it is non-empty. An empty list allows every extension that is not hot.

`policy.prefixes` selects subtrees, relative to each CephFS mount. `a/alice` matches `/dhome00/a/alice` and everything under it, and does not match `/dhome00/a/alice2`. `"/"` is the whole mount. An empty list means the same thing, so the rules apply everywhere until a prefix is set. Listing `"/"` together with a narrower prefix still selects the whole mount. A prefix may be at most 256 bytes, which is as much path as the close probe keeps. The offline walk uses the same list. A file outside the selected subtrees stays where it is, and reconcile moves a warm copy of such a file back to the hot pool. Tape keeps its own `policy.archive.prefixes`.

This keeps the size and extension rules and applies them only under two home directories, on every configured CephFS:

```yaml
policy:
  prefixes:
    - a/alice
    - b/bob
  hot_extensions: [".tmp", ".swp", ".lock", ".partial"]
  realtime:
    min_bytes: 104857600
  offline:
    enabled: true
    min_bytes: 1048576
    access_age: 720h
```

`/dhome00/a/alice/run.tar` and `/dhome03/b/bob/old.dat` are eligible. `/dhome00/c/carol/run.tar` is not.

`policy.realtime.min_bytes` is the close-path cutoff. A file at least that big is queued when the probe sees it close. Zero means the close path uses `min_size` and nothing higher. Files under the cutoff wait for the offline walk.

`policy.fullness` is the ENOSPC guard. When a CephFS is at least `percent` full, both the close path and the scanner queue files of at least `min_bytes`, and the scanner stops requiring an old atime or mtime. `percent: 0` turns the guard off. The agent samples `statfs` at most every 5 seconds. A failed sample does not trigger the guard.

`policy.offline.enabled` turns on a walk of every configured CephFS. The lexicographically first gateway that is currently heartbeating runs it, starting about 20 seconds after process start and then every `interval` (default 24h when enabled and the interval is omitted). The walk reads `ceph.dir.rctime` on each directory. That xattr is the newest change time anywhere under the directory, as `seconds.nanoseconds`. After a directory is listed, the value is stored in the KV under `scan.<sha256 of the path>` together with a stamp of the rules that were applied. The next pass skips a directory whose rctime and stamp are unchanged, which also skips everything beneath it. A directory whose rctime moves during the listing is left unrecorded, so the following pass visits it again. A policy edit changes the stamp, so the next pass walks from scratch. If the xattr is missing, that directory is listed every pass.

The walk has its own size and extension fields. `policy.offline.hot_extensions` is added to the shared hot list. A non-empty `policy.offline.cold_extensions` replaces the shared allow-list for the walk. `access_age` and `modify_age` are independent: a file is queued when it has not been accessed for that long, or when it has not been modified for that long. Zero disables that clock. With both zero, the name and the size are enough. A zero atime or mtime is treated as unknown and does not count as old. Durations use Go units, so 30 days is `720h`.

`policy.offline.reconcile` makes the walk correct the pool as well as select new demotions. It reads `ceph.file.layout.pool`. A missing attribute is treated as the hot pool. A pool that is neither that filesystem's hot pool nor its warm pool is left alone. A warm-pool file the offline policy does not select is promoted. A hot-pool file the policy selects is demoted. With several filesystems those pools are per filesystem (`dhome00_data` and `dhome00_data_cold`). A demotion is not queued when that filesystem's warm pool is disabled. While that filesystem is over `policy.fullness.percent`, promotions are not queued. The hot pool is required for a promotion. Turning reconcile on changes the scan stamp, so the next pass walks the tree again.

## Shared store

Each process embeds a NATS server and a JetStream KV bucket named `tiering`. Once `peers` is set, or the client port is not bound to loopback, every gateway must share `nats.user`, `nats.password`, and a certificate signed by `nats.tls_ca`. The cluster route on port 6222 and the local client both require that password and a client certificate. A loopback server with no peers stays open, which is the single-node case.

- `file.<vol>.<ino>` is one file. `<vol>` is the index of its CephFS in `mounts` (0 with a single `mount`), so every gateway computes the same key. Values are JSON (`internal/record`). Records written by a release that keyed files by device number are not migrated; those files are queued again under the new key.
- `gw.<id>` is that gateway's heartbeat, rewritten every 2 seconds.
- `scan.<sha256>` is one directory's `ceph.dir.rctime` and the policy stamp from the offline walk.
- `bk.<sha256>` is one backup tree: its owning gateway, current full and incremental, next run, and the error from the last failed attempt.
- `hist.<id>` is that gateway's 24-hour dashboard timeline.

Updates that must not race use compare-and-swap on the JetStream revision. Heartbeats are unconditional puts.

With three or more `nats.peers` the bucket is created with 3 replicas. A quorum of those nodes has to be up before the bucket can be created; the open retries for 30 seconds and then the process exits. One or two peers use a single replica, so that deployment does not survive a gateway loss. A cluster is formed only when `cluster_advertise` is set and at least two peers are listed. The peers list includes this node; its own address is not added as a route.

`status`, `enqueue`, and `migrate` dial the local client port and bind the existing bucket. They do not start a second server. If `nats.listen` is `0.0.0.0` or `::`, those commands dial `127.0.0.1`.

### File states

| State | Meaning |
| --- | --- |
| `hot` | Waiting to move onto `cold_pool` (warm). `not_before` holds a retry backoff. |
| `promote` | Waiting to move onto `hot_pool`, from reconcile or `migrate -to performance`. |
| `archive` | Waiting to be copied to tape. |
| `recall` | Waiting to come back from tape. `recall_to` is `performance` or `capacity`. |
| `claimed` | A gateway owns it and holds a lease. |
| `migrating` | Size and mtime settled; the rename is in progress. `frozen_size` and `frozen_mtime` are the snapshot. |
| `cold` | The path now names the `cold_pool` file, after a demotion or a recall to capacity. `inode` is the new inode. |
| `promoted` | The path now names the `hot_pool` file, after a promotion or a recall to performance. |
| `archived` | The bytes are on tape and the inode is sealed. |
| `skipped` | Not a regular file, below `min_size`, or the temp directory is on another mount. |
| `error` | `max_attempts` (default 8) exhausted, or recovery found the source gone. |

`fence` is a random name used for this attempt's temp and hold files. `owner` and `lease_until` are set while the attempt is running. `seen` is the last time a probe event or enqueue touched the record.

## Who migrates which file

Live gateways are the heartbeats younger than 6 seconds. The preferred owner is `inode %` the sorted list of those ids. Any other live gateway may claim the file once it has been waiting for `orphan_after` (default 15s). A gateway that stops heartbeating disappears from the list, and its files become claimable by the rest.

A claim is one compare-and-swap that sets `claimed`, a new fence, the owner, and a lease of `lock_ttl` (default 30s). The lease is extended whenever a third of the TTL has elapsed: while the claim waits for a token from the files-per-second budget, during the copy, and during a tape transfer. `gateway.max_tasks` (default 2) is how many claims this process runs at once. The pending queue holds at most 100,000 keys; a sweep every 5 seconds puts `hot` records back on it.

`ErrBusy`, `ErrOpen`, and cancellation retry after 2 seconds and do not increment `attempts`. `ErrUnstable` and `ErrRaced` do increment `attempts` and use the same backoff as other failures: `(attempts+1) * 10s`, at least 2 seconds and at most 5 minutes.

## The swap

An advisory lock is the lease between migrators. It is not the write barrier. knfsd does not apply `flock` to an ordinary NFS `WRITE`, and a lock on one gateway does not stop a writer on another. CephFS does not implement the immutable inode flag either (`FS_IOC_SETFLAGS` returns `ENOTTY`, Ceph tracker #10679). The barrier is therefore the cluster-wide open check, the wait for a stable size and mtime, and the hold-link comparison after the rename. On a filesystem that has the flag, it is also set while size and mtime settle.

`migrate.Do` does the following:

1. Take `flock(LOCK_EX|LOCK_NB)` on the source. `EWOULDBLOCK` means another migrator has it. If the filesystem does not support the lock, the attempt fails closed.
2. Copy to `<temp_dir>/<fence>.tmp` in 128 KiB chunks, paced by this node's byte budget. `ceph.file.layout.pool` is set to `cold_pool` before the first byte, because a CephFS layout cannot change after data exists. Startup also sets `ceph.dir.layout.pool` on the temp directory.
3. Hardlink the source to `<hold_dir>/<fence>.hold`. The extra link keeps the original inode alive across the rename, which is what makes a rollback possible. The link count is 2 until the hold is removed.
4. Set the immutable flag if the filesystem has one; on CephFS this step is skipped. Wait `stable_window` (default 2s), up to 3 times, until two stats agree on inode, size, and mtime. If the file changed during the first copy, recopy it.
5. Give the temp file the source's owner, `user.*` xattrs, POSIX ACL, mode (including setuid, setgid, and sticky), and finally its atime and mtime. Ceph layout xattrs are not copied. The ctime of the new inode is the time of the swap. The lease record is then stored as `migrating` with the frozen size and mtime.
6. Ask every gateway whether the file is open, clear the flag if it was set, and re-read the KV record. Without the flag the open check is repeated right before the rename. Stat again. If the file moved, is open, or the fence, owner, or lease was lost, stop before the rename.
7. `rename` the temp file onto the path. Both names are on the same mount point. Readers see either the old inode or the complete cold file. Linux returns `EXDEV` across two mount points of the same CephFS, so a letter bind mount is rewritten onto the CephFS mount before this step.
8. Stat the hold link. If size, mtime, or inode differ from the frozen snapshot, a write landed after the last check: `rename` the hold back over the path and retry. If that restore fails, the hold file is kept and the error is `ErrRollback`.
9. On a match, store `cold` (owner cleared, fence still set), remove the hold, sync the parent directory, then clear the fence. If the fence-clear compare-and-swap fails, the file is already cold and the call still succeeds; a later sweep drops a leftover hold.

A client that still has the pre-rename NFSv3 filehandle cached receives `ESTALE` and looks the name up again. That is a visible error, not a torn file.

Writers are never blocked on CephFS. A write that starts while the file is being copied changes its size or mtime, and the attempt either recopies or retries. On a filesystem with the flag, writers are blocked while size and mtime settle, and if the process dies while the flag is set they stay blocked until `lock_ttl` expires. The next sweep calls `migrate.Recover`, which clears the flag. If the hold link shows the original and the path inode has changed, recovery renames the hold back. If the swap completed and the snapshot matches, the record is marked `cold`. Otherwise it returns to `hot` and the temp and hold files are removed.

A write that arrives after the hold has been observed to match, and before it is unlinked, can still be lost. That window is one stat and one unlink, and the open check above is what keeps it empty when every gateway answers. A same-length overwrite that does not change mtime is not detected. CephFS and NFS normally update mtime. Size and mtime are the check; there is no content hash.

The mechanism that would remove the inode change and the rollback window is an MDS layout swap that keeps the inode, the way `lfs migrate` does on Lustre. CephFS userspace cannot do that today.

## Rate

Three limits are configured per gateway, and two for the cluster. `0` on any rate means unlimited. `gateway.max_tasks: 0` is rewritten to 2; a rate of 0 is the way to pause a dimension.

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

One process runs on each gateway, and every gateway uses the same file.

**Mounts.** `mount` is the tree knfsd exports and hpack walks. When that tree is several CephFS filesystems joined by `a`–`z` bind mounts, list the real CephFS mount points in `mounts`. The offline walk and the rename run on those mount points, and fullness is a `statfs` of the filesystem that holds the file. A path that arrives through a letter bind is rewritten onto its CephFS mount before the rename, because Linux `rename` cannot cross mount points, even two mounts of the same filesystem. The rewrite uses `/proc/self/mountinfo`, which is re-read on every sweep and whenever a path does not map, so a bind mount added while the daemon runs is picked up. The order of `mounts` is part of every record key and must be the same on all gateways. Leave `mounts` out when `mount` is itself the only CephFS.

**Pools.** With one CephFS, `hot_pool` and `cold_pool` are the pool names. `cold_pool: none` or `disabled` turns the warm tier off. With several entries in `mounts`, each filesystem has its own pair. The shipped layout is:

| Mount | Hot pool | Warm pool |
| --- | --- | --- |
| `/dhome00` | `dhome00_data` | `dhome00_data_cold` |
| `/dhome01` | `dhome01_data` | `dhome01_data_cold` |
| `/dhome02` | `dhome02_data` | `dhome02_data_cold` |
| `/dhome03` | `dhome03_data` | `dhome03_data_cold` |
| `/dhome04` | `dhome04_data` | `dhome04_data_cold` |

`cold_pool: none` or `disabled` turns every one of those default warm pools off. Any other global `cold_pool` value leaves them on. A mount object replaces one pair, or disables that filesystem's warm pool:

```yaml
mounts:
  - /dhome00
  - path: /dhome02
    cold_pool: none
  - path: /dhome03
    hot_pool: dhome03_data
    cold_pool: dhome03_hdd
```

`/dhome02` then keeps hot pool `dhome02_data` and has no warm pool. `/dhome03` uses `dhome03_hdd` instead of `dhome03_data_cold`. Startup logs `warm pool disabled` for each filesystem that has no warm pool. The close path, fullness, and the offline policy then leave files on that filesystem's hot pool. `enqueue`, `migrate -to capacity`, and a recall to capacity fail with `warm pool is disabled`. Promotion onto the hot pool still runs.

**Scratch directories.** Each CephFS gets `.tiering/tmp` and `.tiering/hold` at its top, for example `/dhome00/.tiering/tmp`. Files there are never migrated. The process creates each `.tiering` directory and puts an empty `.nobackup` file in it, so HPACK skips it. The backup image directory gets the same marker at its top level. A path on a CephFS mount is accepted as `backup.archive_dir` only when that file is already there. `temp_dir` and `hold_dir` override the paths only when `mounts` is omitted, and must then be on `mount`.

**Gateway identity.** `node_id` matches `[A-Za-z0-9_-]+`. `${hostname}` in `node_id` or `nats.cluster_advertise` is replaced with this machine's short name, the part before the first dot, so `cern-nfs-stateless-03.cern.ch` runs as `cern-nfs-stateless-03`. `nats.cluster_advertise` is the `host:port` where the other gateways dial this node's cluster route. `nats.peers` lists every gateway, including this one, as `nats://host:6222`. `nats.listen` and `nats.port` are the local client address.

**Rates.** Give every gateway the same `global` numbers. The smallest non-zero value wins. A byte or file rate of `0` means unlimited.

This is the shipped `config.example.yaml`, with some comments shortened.

```yaml
# One process per gateway. The same file runs on every gateway.
# The RPM installs this file as /etc/cephfs-tiering/config.yaml.

node_id: ${hostname}
# The tree knfsd exports. hpack walks this path.
mount: /cern/home
# CephFS mount points behind the a-z bind mounts. Each gets .tiering/tmp and
# .tiering/hold. rename cannot cross from a letter bind onto another mount.
# Each mount names its hot and warm pool. cold_pool: none disables the
# warm tier on that filesystem. Omitting the names uses <mount>_data and
# <mount>_data_cold. hot_pool and cold_pool below are for a single CephFS.
mounts:
  - path: /dhome00
    hot_pool: dhome00_data
    cold_pool: dhome00_data_cold
  - path: /dhome01
    hot_pool: dhome01_data
    cold_pool: dhome01_data_cold
  - path: /dhome02
    hot_pool: dhome02_data
    cold_pool: dhome02_data_cold
  - path: /dhome03
    hot_pool: dhome03_data
    cold_pool: dhome03_data_cold
  - path: /dhome04
    hot_pool: dhome04_data
    cold_pool: dhome04_data_cold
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
# other extension. prefixes are subtrees of each CephFS, at most 256 bytes.
# "/" is every directory. a/alice is that home on every mount.
# realtime.min_bytes queues a file as soon as it closes.
# fullness lowers that cutoff while a CephFS is at least percent full.
# offline walks each CephFS. It stores each directory's ceph.dir.rctime and
# skips a subtree that has not changed. access_age and modify_age are
# independent: either clock being old enough qualifies the file. Zero
# disables that clock. Durations use Go's units (720h is 30 days).
policy:
  hot_extensions: [".tmp", ".swp", ".lock", ".partial"]
  cold_extensions: []
  prefixes:
    - a/alice
    - b/bob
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
  global_tasks: 8
  bin: xrdcp
  # Compared on every transfer by xrdcp --cksum <type>:source; none disables.
  checksum: adler32
  # Optional. Appended to every tape URL as ?authz=<token>. Not stored on the file.
  token: ""

# One hpack archive per directory at this depth under the mount.
# Level 2 is /cern/home/<letter>/<user>.
# Images stay on this gateway. ZIP volumes go to CTA. Incrementals
# reference the current full. keep retains that many. full_ratio merges
# a new full when the image plus ZIP payload exceeds that fraction.
backup:
  enabled: false
  level: 2
  interval: 24h
  full_ratio: 0.2
  keep: 30
  max_tasks: 1
  bin: hpack
  merge_bin: hmerge
  archive_dir: /var/lib/cephfs-tiering/backup
  zip_prefix: root://xrootd.example:1094//tape/hpack
  volume_size: 10G
  min_size: 1048576
  # Optional. Passed to hpack and hmerge as --authz.
  token: ""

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
# Size and mtime must stay unchanged for this long before the swap.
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
  # Shared by every gateway. Required once peers is set. Replace the password.
  user: cephfs-tiering
  password: replace-this-secret
  tls_cert: /etc/cephfs-tiering/nats.crt
  tls_key: /etc/cephfs-tiering/nats.key
  tls_ca: /etc/cephfs-tiering/nats-ca.crt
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
make build VERSION=0.1.28-1
```

`make build VERSION=...` writes that version into the binary. The dashboard shows it. A build without `VERSION` shows `dev`.

The eBPF object is built on Linux. That machine needs `clang`, `bpftool`, libbpf headers, and `/sys/kernel/btf/vmlinux`. `x86_64` and `aarch64` are the supported architectures.

```
make bpf
```

## RPM

The GitHub workflow `.github/workflows/rpm.yml` builds an EL9 RPM on each push to `main`, on tags `v*`, and on pull requests. It compiles the agent and the eBPF object inside Rocky Linux 9, for `x86_64` and `aarch64`, and uploads the packages as artifacts. A tag also attaches them to the GitHub release.

On EL9, `libbpf-devel` is in the CRB repository, which is disabled by default: `dnf config-manager --set-enabled crb`. Then, on a Linux host with `rpmbuild`, `clang`, `bpftool`, `libbpf-devel`, Go 1.27, and kernel BTF:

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

The package reloads systemd and does not enable the service. The shipped config is the example above. Check the pools, `archive.endpoint`, `backup.zip_prefix`, and the dashboard password, then start the agent.

```
systemctl enable --now cephfs-tiering
```

The unit runs as root. Root covers the probe, the Ceph layout xattrs, and giving the new inode its owner, ACL, and times. The same operations need `CAP_SYS_ADMIN`, `CAP_BPF`, `CAP_PERFMON`, `CAP_CHOWN`, `CAP_FOWNER`, `CAP_FSETID`, and `CAP_DAC_OVERRIDE` if the unit is later run as a non-root user. `CAP_LINUX_IMMUTABLE` matters only on a filesystem that has the immutable flag.

```
cephfs-tiering run -c /etc/cephfs-tiering/config.yaml
cephfs-tiering status -c /etc/cephfs-tiering/config.yaml
cephfs-tiering pause -c /etc/cephfs-tiering/config.yaml -tier
cephfs-tiering pause -c /etc/cephfs-tiering/config.yaml -backup
cephfs-tiering resume -c /etc/cephfs-tiering/config.yaml -tier -backup
cephfs-tiering migrate -c /etc/cephfs-tiering/config.yaml -to capacity /cern/home/a/username/file
cephfs-tiering migrate -c /etc/cephfs-tiering/config.yaml -to performance /cern/home/a/username/file
cephfs-tiering migrate -c /etc/cephfs-tiering/config.yaml -to archive /cern/home/a/username/file
```

`run` stops on `SIGINT` and `SIGTERM`. `status` prints the cluster pause, live gateways, and a count of records in each state. `pause` and `resume` take `-tier`, `-backup`, or both, and write the same document the dashboard writes. `migrate` queues one regular file and still runs while tier transitions are paused. A path under `/cern/home` is rewritten onto its CephFS mount first. `-to capacity` (alias `warm`) demotes it onto `cold_pool`. `-to performance` (alias `hot`) promotes it and requires `hot_pool`. `-to archive` (alias `cold`) copies it to the XRootD endpoint. A file already on tape is pulled back when the target is `performance` or `capacity`. A file that is already claimed is left alone. A file whose `ceph.file.layout.pool` is already the destination is marked done without copying, and a recall of a file that is already back on that disk pool does not download it again. `enqueue` demotes onto the capacity pool. The same requests can be queued by writing `user.cephfs.tier.archive` or `user.cephfs.tier.recall`; the scan clears them after the move.
