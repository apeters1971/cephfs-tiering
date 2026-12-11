#!/bin/bash
# Build cephfs-tiering RPMs into dist/.
# Run on Linux with rpmbuild, clang, bpftool, Go 1.27+, and /sys/kernel/btf/vmlinux.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"

if [[ "$(uname -s)" != "Linux" ]]; then
	echo "RPM builds run on Linux (the GitHub workflow uses Rocky Linux 9)" >&2
	exit 1
fi

for cmd in go clang bpftool rpmbuild tar make; do
	if ! command -v "$cmd" >/dev/null; then
		echo "missing $cmd" >&2
		exit 1
	fi
done
if [[ ! -e /sys/kernel/btf/vmlinux ]]; then
	echo "kernel BTF (/sys/kernel/btf/vmlinux) is required to compile the probe" >&2
	exit 1
fi

# The checkout is owned by the Actions runner, while this container runs as
# root. Git refuses that directory unless it is named safe for this command.
sha=$(git -c "safe.directory=$root" rev-parse --short=12 HEAD)
if [[ -n "${VERSION:-}" ]]; then
	ver=${VERSION#v}
	rel=1
else
	ver=0.1.23
	rel="0.git${sha}"
fi
case "$ver" in
	""|*[!0-9.]*)
		echo "RPM version must be dotted numbers, got ${ver}" >&2
		exit 1
		;;
esac

top="$root/dist/rpmbuild"
rm -rf "$top"
mkdir -p "$top"/{BUILD,RPMS,SOURCES,SPECS,SRPMS} "$root/dist"

stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
dest="$stage/cephfs-tiering-${ver}"
mkdir -p "$dest"
tar -C "$root" \
	--exclude .git \
	--exclude .gocache \
	--exclude bin \
	--exclude dist \
	--exclude internal/probe/bpf/vmlinux.h \
	--exclude '*.bpf.o' \
	-cf - . | tar -C "$dest" -xf -
tar -C "$stage" -czf "$top/SOURCES/cephfs-tiering-${ver}.tar.gz" "cephfs-tiering-${ver}"

rpmbuild -ba packaging/cephfs-tiering.spec \
	--define "_topdir $top" \
	--define "pkgversion $ver" \
	--define "pkgrelease $rel" \
	--define "_build_path $PATH"

cp "$top"/RPMS/*/*.rpm "$root/dist/"
if [[ "$(uname -m)" == "x86_64" ]]; then
	cp "$top"/SRPMS/*.src.rpm "$root/dist/"
fi

echo "wrote:"
ls -1 "$root/dist"/*.rpm
