GO ?= go
BIN := bin/cephfs-tiering

UNAME := $(shell uname -m)
BPF_ARCH :=
ifeq ($(UNAME),x86_64)
BPF_ARCH := x86
endif
ifeq ($(UNAME),aarch64)
BPF_ARCH := arm64
endif
ifeq ($(UNAME),arm64)
BPF_ARCH := arm64
endif

.PHONY: test build bpf rpm

# VERSION is stamped into the binary and shown on the dashboard.
# The RPM build passes the package version and release.
VERSION ?=
LDFLAGS :=
ifneq ($(strip $(VERSION)),)
LDFLAGS := -X cephfs-tiering/internal/version.Version=$(VERSION)
endif

test:
	$(GO) test ./...

build:
	mkdir -p bin
	$(GO) build -ldflags "$(LDFLAGS)" -o $(BIN) ./cmd/cephfs-tiering

# Compile the eBPF object on a Linux gateway. Requires clang, libbpf headers,
# bpftool, and kernel BTF at /sys/kernel/btf/vmlinux.
bpf:
	@test -n "$(BPF_ARCH)" || { echo "unsupported architecture $(UNAME)"; exit 1; }
	@command -v clang >/dev/null || { echo "clang is required"; exit 1; }
	@command -v bpftool >/dev/null || { echo "bpftool is required"; exit 1; }
	@test -e /sys/kernel/btf/vmlinux || { echo "kernel BTF (/sys/kernel/btf/vmlinux) is required"; exit 1; }
	bpftool btf dump file /sys/kernel/btf/vmlinux format c > internal/probe/bpf/vmlinux.h
	clang -O2 -g -Wall -target bpf -D__TARGET_ARCH_$(BPF_ARCH) \
		-Iinternal/probe/bpf \
		-c internal/probe/bpf/probe.c -o internal/probe/bpf/probe.bpf.o
	@echo "wrote internal/probe/bpf/probe.bpf.o"

# Build an RPM. Linux only: needs rpmbuild, clang, bpftool, and kernel BTF.
rpm:
	packaging/build-rpm.sh
