package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"cephfs-tiering/internal/agent"
	"cephfs-tiering/internal/archive"
	"cephfs-tiering/internal/cluster"
	"cephfs-tiering/internal/config"
	"cephfs-tiering/internal/control"
	"cephfs-tiering/internal/dash"
	"cephfs-tiering/internal/fsys"
	"cephfs-tiering/internal/manual"
	"cephfs-tiering/internal/membership"
	"cephfs-tiering/internal/probe"
	"cephfs-tiering/internal/probe/bpf"
	"cephfs-tiering/internal/probe/fan"
	"cephfs-tiering/internal/record"
	"cephfs-tiering/internal/volume"
)

const usageText = `cephfs-tiering runs on each gateway that exports CephFS over knfsd.

The probe (eBPF fentry, or fanotify) records create/close events and writes
candidates into a NATS JetStream KV clustered across the gateways. Each
gateway then copies hot files into the cold pool and renames them into place.
A hardlink of the original is kept across that rename so a write that lands
in the gap is restored instead of discarded. Advisory locks are not used as
the write barrier: knfsd does not take them for ordinary NFS writes.

The global byte and file rates are split across the gateways that currently
have work. A gateway that stops heartbeating loses its share on the next round.

  cephfs-tiering run -c /etc/cephfs-tiering/config.yaml
  cephfs-tiering status -c /etc/cephfs-tiering/config.yaml
  cephfs-tiering pause -c /etc/cephfs-tiering/config.yaml -tier
  cephfs-tiering pause -c /etc/cephfs-tiering/config.yaml -backup
  cephfs-tiering resume -c /etc/cephfs-tiering/config.yaml -tier
  cephfs-tiering resume -c /etc/cephfs-tiering/config.yaml -backup
  cephfs-tiering migrate -c /etc/cephfs-tiering/config.yaml -to capacity /mnt/cephfs/path
  cephfs-tiering migrate -c /etc/cephfs-tiering/config.yaml -to performance /mnt/cephfs/path
  cephfs-tiering migrate -c /etc/cephfs-tiering/config.yaml -to archive /mnt/cephfs/path
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usageText)
		os.Exit(2)
	}
	switch os.Args[1] {
	case "run":
		run(os.Args[2:])
	case "status":
		status(os.Args[2:])
	case "pause":
		setControl(os.Args[2:], true)
	case "resume":
		setControl(os.Args[2:], false)
	case "enqueue":
		enqueue(os.Args[2:])
	case "migrate":
		migrateFile(os.Args[2:])
	case "help", "-h", "--help":
		fmt.Fprint(os.Stdout, usageText)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", os.Args[1], usageText)
		os.Exit(2)
	}
}

func run(args []string) {
	cfg := load(args)
	log := slog.Default()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	running, err := cluster.Start(ctx, cluster.Options{
		NodeID:    cfg.NodeID,
		Listen:    cfg.NATS.Listen,
		Port:      cfg.NATS.Port,
		Name:      cfg.NATS.ClusterName,
		Advertise: cfg.NATS.ClusterAdvertise,
		Peers:     cfg.NATS.Peers,
		StoreDir:  cfg.NATS.StoreDir,
		Auth:      natsAuth(cfg),
	})
	if err != nil {
		log.Error("nats", "err", err)
		os.Exit(1)
	}
	defer running.Close()
	log.Info("kv ready", "replicas", running.Replicas, "url", running.NC.ConnectedUrl())

	var series *dash.Series
	if cfg.Dashboard.On() {
		series = dash.NewSeries()
		if err := series.Bind(ctx, cfg.NodeID, running.Store); err != nil {
			// The chart starts empty. Tiering does not depend on this read.
			log.Warn("dashboard history", "err", err)
		}
		if _, err := dash.Start(ctx, cfg, running.Store, log); err != nil {
			log.Error("dashboard", "err", err)
			os.Exit(1)
		}
	}

	p, err := openProbe(cfg)
	if err != nil {
		log.Error("probe", "err", err)
		os.Exit(1)
	}
	if p != nil {
		defer p.Close()
	}
	ag := agent.New(cfg, running.Store, fsys.NewOS(), p, running.NC, log)
	ag.SetActivity(series)
	if err := ag.Run(ctx); err != nil {
		log.Error("agent", "err", err)
		os.Exit(1)
	}
}

func status(args []string) {
	cfg := load(args)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, nc, err := cluster.Connect(ctx, cfg.ClientURL(), natsAuth(cfg), cfg.NATS.ClusterAdvertise)
	if err != nil {
		fmt.Fprintf(os.Stderr, "connect %s: %v\n", cfg.ClientURL(), err)
		os.Exit(1)
	}
	defer nc.Close()
	gws, err := st.List(ctx, "gw.")
	if err != nil {
		fmt.Fprintf(os.Stderr, "gateways: %v\n", err)
		os.Exit(1)
	}
	ctrl, err := control.Load(ctx, st)
	if err != nil {
		fmt.Fprintf(os.Stderr, "control: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("control: tier=%s backup=%s\n", controlLine(ctrl.TierPaused, ctrl.TierBy, ctrl.TierAt), controlLine(ctrl.BackupPaused, ctrl.BackupBy, ctrl.BackupAt))
	fmt.Println("gateways:")
	now := time.Now()
	for _, kv := range gws {
		var beat membership.Beat
		if json.Unmarshal(kv.Value, &beat) != nil || beat.ID == "" {
			continue
		}
		age := now.Sub(time.Unix(0, beat.At)).Round(time.Millisecond)
		fmt.Printf("  %s demand=%d active=%d age=%s\n", beat.ID, beat.Demand, beat.Active, age)
	}
	files, err := st.List(ctx, "file.")
	if err != nil {
		fmt.Fprintf(os.Stderr, "files: %v\n", err)
		os.Exit(1)
	}
	counts := map[record.State]int{}
	for _, kv := range files {
		rec, err := record.Unmarshal(kv.Value)
		if err != nil {
			continue
		}
		counts[rec.State]++
	}
	fmt.Printf("files: hot=%d promote=%d claimed=%d migrating=%d cold=%d promoted=%d archive=%d archived=%d recall=%d skipped=%d error=%d\n",
		counts[record.StateHot], counts[record.StatePromote], counts[record.StateClaimed], counts[record.StateMigrating],
		counts[record.StateCold], counts[record.StatePromoted], counts[record.StateArchive], counts[record.StateArchived],
		counts[record.StateRecall], counts[record.StateSkipped], counts[record.StateError])
}

func enqueue(args []string) {
	fs := flag.NewFlagSet("enqueue", flag.ExitOnError)
	configPath := fs.String("c", "", "config file")
	_ = fs.Parse(args)
	if *configPath == "" || fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: cephfs-tiering enqueue -c config.yaml PATH")
		os.Exit(2)
	}
	inject(*configPath, fs.Arg(0), "capacity")
}

func migrateFile(args []string) {
	fs := flag.NewFlagSet("migrate", flag.ExitOnError)
	configPath := fs.String("c", "", "config file")
	to := fs.String("to", "", "performance|hot, capacity|warm, or archive|cold")
	_ = fs.Parse(args)
	if *configPath == "" || *to == "" || fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: cephfs-tiering migrate -c config.yaml -to performance|capacity|archive PATH")
		os.Exit(2)
	}
	inject(*configPath, fs.Arg(0), *to)
}

func inject(configPath, path, to string) {
	cfg, err := config.Load(configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	target, recallTo, err := record.Resolve(to)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if target == record.TargetArchive && cfg.Archive.Endpoint == "" {
		fmt.Fprintln(os.Stderr, "archive.endpoint is not configured")
		os.Exit(1)
	}
	table, _ := volume.Load()
	placed, err := volume.Place(path, cfg.CephMounts(), table)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s\n", err)
		os.Exit(1)
	}
	path = placed
	vol, ok := volume.Index(cfg.CephMounts(), path)
	if !ok {
		fmt.Fprintf(os.Stderr, "%s is not on a configured mount\n", path)
		os.Exit(1)
	}
	osfs := fsys.NewOS()
	info, err := osfs.Stat(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if archive.OnTape(osfs, path) && (target == record.TargetHot || target == record.TargetCold) {
		target = record.TargetRecall
	}
	mount, _ := volume.Containing(cfg.CephMounts(), path)
	hot, warm := cfg.Pools(mount)
	if (target == record.TargetHot || (target == record.TargetRecall && recallTo == "performance")) && hot == "" {
		fmt.Fprintln(os.Stderr, "hot_pool is not configured")
		os.Exit(1)
	}
	if (target == record.TargetCold || (target == record.TargetRecall && recallTo == "capacity")) && warm == "" {
		fmt.Fprintln(os.Stderr, "warm pool is disabled")
		os.Exit(1)
	}
	if target == record.TargetRecall && cfg.Archive.Endpoint == "" {
		fmt.Fprintln(os.Stderr, "archive.endpoint is not configured")
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, nc, err := cluster.Connect(ctx, cfg.ClientURL(), natsAuth(cfg), cfg.NATS.ClusterAdvertise)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer nc.Close()
	seen := time.Now().Add(-cfg.MinIdle.D())
	key, err := manual.Queue(ctx, st, path, vol, info, target, recallTo, seen)
	if err != nil {
		fmt.Fprintf(os.Stderr, "migrate %s: %v\n", path, err)
		os.Exit(1)
	}
	fmt.Printf("queued %s -> %s (%s)\n", path, to, key)
}

func setControl(args []string, paused bool) {
	fs := flag.NewFlagSet("control", flag.ExitOnError)
	configPath := fs.String("c", "", "config file")
	tier := fs.Bool("tier", false, "pause or resume tier transitions")
	backup := fs.Bool("backup", false, "pause or resume scheduled backups")
	_ = fs.Parse(args)
	if *configPath == "" || (!*tier && !*backup) {
		fmt.Fprintln(os.Stderr, "usage: cephfs-tiering pause|resume -c config.yaml [-tier] [-backup]")
		os.Exit(2)
	}
	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	patch := control.Patch{}
	if *tier {
		v := paused
		patch.TierPaused = &v
	}
	if *backup {
		v := paused
		patch.BackupPaused = &v
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, nc, err := cluster.Connect(ctx, cfg.ClientURL(), natsAuth(cfg), cfg.NATS.ClusterAdvertise)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer nc.Close()
	got, err := control.Apply(ctx, st, cfg.NodeID, time.Now(), patch)
	if err != nil {
		fmt.Fprintf(os.Stderr, "control: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("tier transitions: %s\n", controlLine(got.TierPaused, got.TierBy, got.TierAt))
	fmt.Printf("backup: %s\n", controlLine(got.BackupPaused, got.BackupBy, got.BackupAt))
}

func controlLine(paused bool, by string, at int64) string {
	if by == "" {
		if paused {
			return "paused"
		}
		return "running"
	}
	when := time.Unix(0, at).UTC().Format(time.RFC3339)
	if paused {
		return fmt.Sprintf("paused by %s at %s", by, when)
	}
	return fmt.Sprintf("running, resumed by %s at %s", by, when)
}

func natsAuth(cfg config.Config) cluster.Auth {
	return cluster.Auth{
		User: cfg.NATS.User, Password: cfg.NATS.Password,
		Cert: cfg.NATS.TLSCert, Key: cfg.NATS.TLSKey, CA: cfg.NATS.TLSCA,
	}
}

func load(args []string) config.Config {
	fs := flag.NewFlagSet("cephfs-tiering", flag.ExitOnError)
	path := fs.String("c", "", "config file")
	_ = fs.Parse(args)
	if *path == "" {
		fmt.Fprintln(os.Stderr, "missing -c config.yaml")
		os.Exit(2)
	}
	cfg, err := config.Load(*path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	return cfg
}

func openProbe(cfg config.Config) (probe.Probe, error) {
	onlyNew := !cfg.IncludeRewrites
	switch cfg.Probe {
	case "none":
		return nil, nil
	case "fanotify":
		return fan.New(cfg.CephMounts(), onlyNew)
	case "ebpf":
		return bpf.New(cfg.ProbeObject, cfg.CephMounts(), onlyNew)
	case "auto":
		p, err := bpf.New(cfg.ProbeObject, cfg.CephMounts(), onlyNew)
		if err == nil {
			slog.Info("probe", "kind", "ebpf", "object", cfg.ProbeObject)
			return p, nil
		}
		slog.Warn("ebpf probe unavailable", "err", err)
		fp, ferr := fan.New(cfg.CephMounts(), onlyNew)
		if ferr != nil {
			return nil, fmt.Errorf("ebpf: %v; fanotify: %w", err, ferr)
		}
		slog.Info("probe", "kind", "fanotify")
		return fp, nil
	default:
		return nil, fmt.Errorf("unknown probe %q", cfg.Probe)
	}
}
