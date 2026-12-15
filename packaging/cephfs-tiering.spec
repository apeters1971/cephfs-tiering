# Go 1.27 or newer must be on PATH. Enterprise Linux does not ship it.
# The eBPF object is GPL-2.0-only: the kernel requires that license for the
# helpers this probe calls. Userspace is shipped in the same package.
%{!?pkgversion:%global pkgversion 0.1.28}
%{!?pkgrelease:%global pkgrelease 1}
%{!?_build_path:%global _build_path /usr/bin:/bin}
# Go 1.25+ emits DWARF 5. debugedit on Rocky Linux 9 cannot read it, so the
# generated debugsource file list is empty and the build fails.
%global debug_package %{nil}

Name:           cephfs-tiering
Version:        %{pkgversion}
Release:        %{pkgrelease}%{?dist}
Summary:        Demote closed CephFS files from a hot pool to a cold pool

License:        GPL-2.0-only
URL:            https://github.com/apeters1971/cephfs-tiering
Source0:        %{name}-%{version}.tar.gz

ExclusiveArch:  x86_64 aarch64
BuildRequires:  make
BuildRequires:  clang
BuildRequires:  bpftool
BuildRequires:  libbpf-devel
BuildRequires:  systemd-rpm-macros

Requires:       systemd

%description
cephfs-tiering runs on gateways that export CephFS over knfsd. An eBPF
probe records files as they are created and closed. The agent copies each
file onto the cold pool and renames it into place, keeping a hardlink so a
write that lands in the gap can be restored.

%prep
%setup -q

%build
export PATH="%{_build_path}"
export CGO_ENABLED=0
# The build tree sits inside the git checkout. Go walks up to it and asks
# git for a stamp, which fails when the checkout has another owner. The
# package release already carries the revision.
export GOFLAGS="-mod=readonly -buildvcs=false"
make build VERSION=%{version}-%{release}
make bpf

%install
install -D -m 0755 bin/cephfs-tiering %{buildroot}%{_bindir}/cephfs-tiering
install -D -m 0644 internal/probe/bpf/probe.bpf.o %{buildroot}%{_libexecdir}/cephfs-tiering/probe.bpf.o
install -D -m 0644 deploy/cephfs-tiering.service %{buildroot}%{_unitdir}/cephfs-tiering.service
install -D -m 0644 config.example.yaml %{buildroot}%{_sysconfdir}/cephfs-tiering/config.yaml

%post
%systemd_post cephfs-tiering.service

%preun
%systemd_preun cephfs-tiering.service

%postun
%systemd_postun_with_restart cephfs-tiering.service

%files
%doc README.md
%{_bindir}/cephfs-tiering
%dir %{_libexecdir}/cephfs-tiering
%{_libexecdir}/cephfs-tiering/probe.bpf.o
%{_unitdir}/cephfs-tiering.service
%dir %{_sysconfdir}/cephfs-tiering
%config(noreplace) %{_sysconfdir}/cephfs-tiering/config.yaml

%changelog
* Tue Dec 15 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.28-1
- Keep 30 daily incrementals, merge one into a full at 20% of the full, and plot each tree across that window.

* Tue Dec 15 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.27-1
- Count the SquashFS image in the incremental backup size, so an incremental of small files is no longer shown as 0 B.

* Tue Dec 15 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.26-1
- Show trees still waiting for a full or an incremental, and list each failed backup with its error.

* Fri Dec 11 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.25-1
- Show how many backup files are in the SquashFS image and how many are in the ZIP.

* Fri Dec 11 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.24-1
- Remove leftover remote archives with xrdfs, and report ZIP volume count and size while a backup is running.

* Fri Dec 11 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.23-1
- Allow a remote SquashFS archive prefix, and show progress while a backup is running.

* Fri Dec 11 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.22-1
- Show logical and compressed backup sizes, and split ZIP volumes at 10G by default.

* Fri Dec 11 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.21-1
- Remove an archive directory left by a failed or interrupted backup.

* Fri Dec 11 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.20-1
- Schedule each backup on any live gateway, and keep the SquashFS image in archive_dir.

* Fri Dec 11 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.19-1
- Show failed backups in red on the dashboard backup chart.

* Fri Dec 11 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.18-1
- Allow backup images on a CephFS mount when the directory contains .nobackup.

* Fri Dec 11 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.17-1
- Pause tier transitions and backup from the dashboard or the CLI, on every gateway.

* Wed Dec 09 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.16-1
- Show queued files split by the tier they leave and the tier they join.
- Leave a file that is already on the destination pool in place.

* Wed Dec 09 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.15-1
- Give each of eight gateways a tape slot by default.
- Retry the dashboard history read during a restart instead of exiting.

* Wed Dec 09 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.14-1
- Split the dashboard chart and live animation into migration, recall, and their failures.

* Wed Dec 09 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.13-1
- Show the running binary version on the dashboard.

* Wed Dec 09 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.12-1
- Recall onto a new file so the sealed stub keeps its pool, and count recalls apart from migrations.

* Wed Dec 09 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.11-1
- Count an archived file by the size copied to tape, not the empty sealed inode.

* Wed Dec 09 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.10-1
- Leave XrdSecPROTOCOL unset so xrdcp follows the server order on redirections.

* Wed Dec 09 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.9-1
- Run xrdcp with XrdSecPROTOCOL=sss so a failed SSS handshake is not retried as UNIX.

* Wed Dec 09 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.8-1
- Point the service at /root/.xrd/sss.keytab so xrdcp authenticates with SSS.

* Wed Dec 09 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.7-1
- Check the NATS certificate against the advertised hostname when migrate dials 127.0.0.1.

* Wed Dec 09 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.6-1
- Pass an optional backup storage token to hpack and hmerge as --authz.

* Tue Dec 08 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.5-1
- Redesign the dashboard with a live gateway-to-CephFS architecture diagram, custom logo, interactive charts, and light/dark themes.

* Tue Dec 08 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.4-1
- Show the loaded configuration on the dashboard. Passwords and the tape token stay off the page.

* Tue Dec 08 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.3-1
- Show each mount's hot and warm pool, and a subtree policy, in the example configuration.

* Tue Dec 08 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.2-1
- Give each CephFS its own hot and warm pools, and skip demotion when the warm pool is disabled.
- Select disk-tier files by subtree. "/" is the whole mount.

* Tue Dec 08 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.1-1
- Send an optional cold-storage token on tape transfers.

* Mon Dec 07 2026 Andreas Joachim Peters <andreas.joachim.peters@cern.ch> - 0.1.0-1
- Package the gateway agent, the eBPF probe, and the systemd service.
