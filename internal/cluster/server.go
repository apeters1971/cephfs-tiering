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

// Auth is the shared client and route credential. Cert, Key, and CA turn on
// mutual TLS. All three are set together, or none are.
type Auth struct {
	User     string
	Password string
	Cert     string
	Key      string
	CA       string
}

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
	Auth      Auth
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
		Username:   opt.Auth.User,
		Password:   opt.Auth.Password,
	}
	if opt.Auth.Cert != "" {
		tlsCfg, err := server.GenTLSConfig(&server.TLSConfigOpts{
			CertFile: opt.Auth.Cert,
			KeyFile:  opt.Auth.Key,
			CaFile:   opt.Auth.CA,
			Verify:   true,
			Timeout:  2,
		})
		if err != nil {
			return nil, fmt.Errorf("nats tls: %w", err)
		}
		tlsCfg.RootCAs = tlsCfg.ClientCAs
		sopts.TLSConfig = tlsCfg
		sopts.TLSVerify = true
		sopts.TLSTimeout = 2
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
			if opt.Auth.User != "" {
				u.User = url.UserPassword(opt.Auth.User, opt.Auth.Password)
			}
			routes = append(routes, u)
		}
		cluster := server.ClusterOpts{
			Name:      opt.Name,
			Host:      "0.0.0.0",
			Port:      port,
			Advertise: opt.Advertise,
			Username:  opt.Auth.User,
			Password:  opt.Auth.Password,
		}
		if sopts.TLSConfig != nil {
			cluster.TLSConfig = sopts.TLSConfig.Clone()
			cluster.TLSTimeout = 2
		}
		sopts.Cluster = cluster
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
	dial, err := dialOptions(opt.Auth, serverName(opt.Advertise))
	if err != nil {
		ns.Shutdown()
		ns.WaitForShutdown()
		return nil, err
	}
	nc, err := nats.Connect("nats://"+addr, dial...)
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

// Connect opens the bucket on an already running server. advertise is
// cluster_advertise (host:port). A client URL of 127.0.0.1 is checked
// against that hostname, which is the name on the gateway certificate.
func Connect(ctx context.Context, rawURL string, auth Auth, advertise string) (store.Store, *nats.Conn, error) {
	dial, err := dialOptions(auth, certName(rawURL, advertise))
	if err != nil {
		return nil, nil, err
	}
	nc, err := nats.Connect(rawURL, dial...)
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

func serverName(advertise string) string {
	host, _, err := net.SplitHostPort(advertise)
	if err != nil {
		return ""
	}
	return host
}

// certName is the hostname to check when rawURL dials an IP or localhost.
// The gateway certificate carries the cluster advertise name. A URL that
// already uses a hostname is verified as that name.
func certName(rawURL, advertise string) string {
	if advertise == "" {
		return ""
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	host := u.Hostname()
	if host == "" || (host != "localhost" && net.ParseIP(host) == nil) {
		return ""
	}
	return serverName(advertise)
}

// dialOptions presents the shared password and, when configured, the client
// certificate. serverName is the name on the certificate when the dial
// address is a loopback and would not match it.
func dialOptions(auth Auth, name string) ([]nats.Option, error) {
	opts := []nats.Option{nats.Name("cephfs-tiering")}
	if auth.User != "" || auth.Password != "" {
		opts = append(opts, nats.UserInfo(auth.User, auth.Password))
	}
	if auth.Cert == "" {
		return opts, nil
	}
	cfg, err := server.GenTLSConfig(&server.TLSConfigOpts{
		CertFile: auth.Cert,
		KeyFile:  auth.Key,
		CaFile:   auth.CA,
		Verify:   true,
	})
	if err != nil {
		return nil, fmt.Errorf("nats tls: %w", err)
	}
	client := cfg.Clone()
	client.RootCAs = cfg.ClientCAs
	client.ServerName = name
	return append(opts, nats.Secure(client)), nil
}

func sameHost(peer, advertise string) bool {
	u, err := url.Parse(peer)
	if err != nil {
		return false
	}
	return u.Host == advertise
}
