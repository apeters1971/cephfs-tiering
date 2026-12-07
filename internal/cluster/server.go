// Package cluster embeds one NATS server per gateway and joins them into a
// JetStream cluster. The tiering bucket is the shared KV.
package cluster

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	"cephfs-tiering/internal/store"
	"cephfs-tiering/internal/store/natsstore"
)

// Options starts one embedded server. Leave Peers empty for a single node.
// Peers is every gateway's cluster URL, including this node. Advertise is
// this node's host:port as the others dial it.
type Options struct {
	NodeID    string
	Listen    string
	Port      int
	Name      string
	Advertise string
	Peers     []string
	StoreDir  string
	Memory    bool
	Quiet     bool
}

// Running is a server plus the shared bucket.
type Running struct {
	Server   *server.Server
	NC       *nats.Conn
	Store    store.Store
	Replicas int
}

func (r *Running) Close() {
	if r == nil {
		return
	}
	if r.NC != nil {
		r.NC.Close()
	}
	if r.Server != nil {
		r.Server.Shutdown()
		r.Server.WaitForShutdown()
	}
}

// Replicas is 3 once three or more gateways are configured, otherwise 1.
// JetStream wants an odd replica count and a quorum of those nodes up.
func Replicas(peers int) int {
	if peers >= 3 {
		return 3
	}
	return 1
}

// Start runs the embedded server and opens the bucket.
func Start(ctx context.Context, opt Options) (*Running, error) {
	if opt.Listen == "" {
		opt.Listen = "127.0.0.1"
	}
	if opt.Port == 0 {
		opt.Port = -1
	}
	if opt.Name == "" {
		opt.Name = "cephfs-tiering"
	}
	sopts := &server.Options{
		ServerName: opt.NodeID,
		Host:       opt.Listen,
		Port:       opt.Port,
		NoSigs:     true,
		NoLog:      opt.Quiet,
		JetStream:  true,
		StoreDir:   opt.StoreDir,
	}
	replicas := 1
	if opt.Advertise != "" && len(opt.Peers) >= 2 {
		_, portStr, err := net.SplitHostPort(opt.Advertise)
		if err != nil {
			return nil, fmt.Errorf("cluster_advertise: %w", err)
		}
		port, err := net.LookupPort("tcp", portStr)
		if err != nil {
			return nil, fmt.Errorf("cluster port: %w", err)
		}
		var routes []*url.URL
		for _, peer := range opt.Peers {
			if sameHost(peer, opt.Advertise) {
				continue
			}
			u, err := url.Parse(peer)
			if err != nil {
				return nil, fmt.Errorf("peer %s: %w", peer, err)
			}
			routes = append(routes, u)
		}
		sopts.Cluster = server.ClusterOpts{
			Name:      opt.Name,
			Host:      "0.0.0.0",
			Port:      port,
			Advertise: opt.Advertise,
		}
		sopts.Routes = routes
		replicas = Replicas(len(opt.Peers))
	}
	ns, err := server.NewServer(sopts)
	if err != nil {
		return nil, err
	}
	ns.Start()
	if !ns.ReadyForConnections(10 * time.Second) {
		ns.Shutdown()
		ns.WaitForShutdown()
		return nil, fmt.Errorf("nats did not become ready")
	}
	addr := ns.Addr().String()
	nc, err := nats.Connect("nats://"+addr, nats.Name("cephfs-tiering-"+opt.NodeID))
	if err != nil {
		ns.Shutdown()
		ns.WaitForShutdown()
		return nil, err
	}
	st, err := natsstore.Open(ctx, nc, replicas, opt.Memory)
	if err != nil {
		nc.Close()
		ns.Shutdown()
		ns.WaitForShutdown()
		return nil, err
	}
	return &Running{Server: ns, NC: nc, Store: st, Replicas: replicas}, nil
}

// Connect opens the bucket on an already running server.
func Connect(ctx context.Context, rawURL string) (store.Store, *nats.Conn, error) {
	nc, err := nats.Connect(rawURL, nats.Name("cephfs-tiering"))
	if err != nil {
		return nil, nil, err
	}
	st, err := natsstore.Bind(ctx, nc)
	if err != nil {
		nc.Close()
		return nil, nil, err
	}
	return st, nc, nil
}

func sameHost(peer, advertise string) bool {
	u, err := url.Parse(peer)
	if err != nil {
		return false
	}
	return u.Host == advertise
}
