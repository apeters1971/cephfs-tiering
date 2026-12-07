//go:build ignore

// CephFS open/close probe for gateway nodes.
//
// Build on the gateway (needs kernel BTF and libbpf headers):
//
//	make bpf
//
// The program attaches to fentry/vfs_open and fentry/filp_close, keeps an
// open count for regular files on the CephFS superblock, and emits one
// ringbuf record when a created or written file drops to zero opens.
// knfsd enters these VFS functions, so NFS clients are included.
// bpf_d_path (Linux 5.10+) fills the path. Our own process is ignored via
// the ignore_tgid map so the migrator's reads are not candidates.
//
// FMODE_CREATED is a kernel constant and is not CO-RE relocated. A new file
// is also detected by a zero size at open, so a mismatched bit does not
// hide creates.

#include "vmlinux.h"
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>
#include <bpf/bpf_core_read.h>

#define CEPH_SUPER_MAGIC 0x00c36400ULL
#define FMODE_WRITE      0x2u
#define FMODE_CREATED    0x100000u
#define S_IFMT           0170000
#define S_IFREG          0100000
#define OP_CLOSE         2u
#define FL_CREATED       1u
#define FL_WRITTEN       2u
#define PATH_MAX_        256

char LICENSE[] SEC("license") = "GPL";

struct ikey {
	__u64 dev;
	__u64 ino;
};

/* Named to avoid the kernel's enum state, which vmlinux.h declares. */
struct tier_open {
	__s32 opens;
	__u8 created;
	__u8 written;
	__u8 pad[2];
};

struct event {
	__u64 ino;
	__u64 dev;
	__u64 size;
	__u32 tgid;
	__u32 op;
	__u32 flags;
	__u32 path_len;
	char path[PATH_MAX_];
};

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 1 << 20);
	__type(key, struct ikey);
	__type(value, struct tier_open);
} states SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_RINGBUF);
	__uint(max_entries, 1 << 22);
} events SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 64);
	__type(key, __u32);
	__type(value, __u8);
} ignore_tgid SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_ARRAY);
	__uint(max_entries, 1);
	__type(key, __u32);
	__type(value, __u64);
} target_dev SEC(".maps");

// vol_devs lists every CephFS on this gateway. A bind mount of one of them
// has the same superblock, so an open through a letter directory matches.
struct {
	__uint(type, BPF_MAP_TYPE_HASH);
	__uint(max_entries, 8);
	__type(key, __u32);
	__type(value, __u8);
} vol_devs SEC(".maps");

struct {
	__uint(type, BPF_MAP_TYPE_ARRAY);
	__uint(max_entries, 1);
	__type(key, __u32);
	__type(value, __u64);
} drops SEC(".maps");

static __always_inline void bump_drop(void)
{
	__u32 k = 0;
	__u64 *v = bpf_map_lookup_elem(&drops, &k);
	if (v)
		__sync_fetch_and_add(v, 1);
}

static __always_inline int want_file(struct file *file, struct ikey *key, __u64 *size, __u32 *mode_flags)
{
	__u64 pidtgid = bpf_get_current_pid_tgid();
	__u32 tgid = pidtgid >> 32;
	if (bpf_map_lookup_elem(&ignore_tgid, &tgid))
		return 0;

	struct inode *inode = BPF_CORE_READ(file, f_inode);
	if (!inode)
		return 0;
	__u16 imode = BPF_CORE_READ(inode, i_mode);
	if ((imode & S_IFMT) != S_IFREG)
		return 0;
	__u64 magic = BPF_CORE_READ(inode, i_sb, s_magic);
	if (magic != CEPH_SUPER_MAGIC)
		return 0;
	__u32 dev32 = BPF_CORE_READ(inode, i_sb, s_dev);
	if (!bpf_map_lookup_elem(&vol_devs, &dev32)) {
		__u32 zk = 0;
		__u64 *want = bpf_map_lookup_elem(&target_dev, &zk);
		if (!want || !*want || *want != dev32)
			return 0;
	}

	key->dev = dev32;
	key->ino = BPF_CORE_READ(inode, i_ino);
	*size = BPF_CORE_READ(inode, i_size);
	*mode_flags = BPF_CORE_READ(file, f_mode);
	return 1;
}

static __always_inline void note_open(struct ikey *key, __u8 created, __u8 written)
{
	struct tier_open *s = bpf_map_lookup_elem(&states, key);
	if (!s) {
		struct tier_open init = {};
		init.opens = 1;
		init.created = created;
		init.written = written;
		if (bpf_map_update_elem(&states, key, &init, BPF_NOEXIST) == 0)
			return;
		s = bpf_map_lookup_elem(&states, key);
		if (!s) {
			bump_drop();
			return;
		}
	}
	__sync_fetch_and_add(&s->opens, 1);
	if (created)
		s->created = 1;
	if (written)
		s->written = 1;
}

static __always_inline void emit_close(struct file *file, struct ikey *key, __u64 size, __u8 created, __u8 written)
{
	struct event *e = bpf_ringbuf_reserve(&events, sizeof(*e), 0);
	if (!e) {
		bump_drop();
		return;
	}
	e->ino = key->ino;
	e->dev = key->dev;
	e->size = size;
	e->tgid = bpf_get_current_pid_tgid() >> 32;
	e->op = OP_CLOSE;
	e->flags = 0;
	if (created)
		e->flags |= FL_CREATED;
	if (written)
		e->flags |= FL_WRITTEN;
	e->path_len = 0;
	int n = bpf_d_path(&file->f_path, e->path, sizeof(e->path));
	if (n <= 0) {
		bpf_ringbuf_discard(e, 0);
		return;
	}
	e->path_len = n;
	bpf_ringbuf_submit(e, 0);
}

static __always_inline int on_open_file(struct file *file)
{
	struct ikey key = {};
	__u64 size = 0;
	__u32 fmode = 0;
	if (!want_file(file, &key, &size, &fmode))
		return 0;
	__u8 created = (fmode & FMODE_CREATED) || size == 0;
	__u8 written = (fmode & FMODE_WRITE) != 0;
	note_open(&key, created, written);
	return 0;
}

static __always_inline int on_close_file(struct file *file)
{
	struct ikey key = {};
	__u64 size = 0;
	__u32 fmode = 0;
	if (!want_file(file, &key, &size, &fmode))
		return 0;
	struct tier_open *s = bpf_map_lookup_elem(&states, &key);
	if (!s)
		return 0;
	__s32 prev = __sync_fetch_and_add(&s->opens, -1);
	if (prev != 1)
		return 0;
	if (!s->created && !s->written)
		return 0;
	emit_close(file, &key, size, s->created, s->written);
	return 0;
}

SEC("fentry/vfs_open")
int BPF_PROG(on_open, struct path *path, struct file *file)
{
	(void)path;
	return on_open_file(file);
}

SEC("fentry/filp_close")
int BPF_PROG(on_close, struct file *filp, void *id)
{
	(void)id;
	return on_close_file(filp);
}
