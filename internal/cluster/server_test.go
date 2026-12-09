package cluster

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"cephfs-tiering/internal/store"
)

func TestEmbeddedKV(t *testing.T) {
	ctx := context.Background()
	r, err := Start(ctx, Options{
		NodeID:   "gw1",
		Listen:   "127.0.0.1",
		Port:     -1,
		StoreDir: t.TempDir(),
		Memory:   true,
		Quiet:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	rev, err := r.Store.Create(ctx, "file.1.2", []byte("a"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Store.Create(ctx, "file.1.2", []byte("b")); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("create again: %v", err)
	}
	next, err := r.Store.CAS(ctx, "file.1.2", []byte("c"), rev)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Store.CAS(ctx, "file.1.2", []byte("d"), rev); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale cas: %v", err)
	}
	got, gotRev, err := r.Store.Get(ctx, "file.1.2")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "c" || gotRev != next {
		t.Fatalf("got %q rev %d", got, gotRev)
	}
	list, err := r.Store.List(ctx, "file.")
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].Key != "file.1.2" {
		t.Fatalf("list %+v", list)
	}
}

func TestPasswordRejectsAnAnonymousClient(t *testing.T) {
	r, err := Start(context.Background(), Options{
		NodeID:   "gw1",
		Listen:   "127.0.0.1",
		Port:     -1,
		StoreDir: t.TempDir(),
		Memory:   true,
		Quiet:    true,
		Auth:     Auth{User: "cephfs-tiering", Password: "secret-secret"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	nc, err := nats.Connect(r.NC.ConnectedUrl())
	if err == nil {
		nc.Close()
		t.Fatal("anonymous client was accepted")
	}
}

func TestCertNameUsesTheAdvertisedHostForAnIP(t *testing.T) {
	if got := certName("nats://127.0.0.1:4222", "gw.example:6222"); got != "gw.example" {
		t.Fatal(got)
	}
	if got := certName("nats://[::1]:4222", "gw.example:6222"); got != "gw.example" {
		t.Fatal(got)
	}
	if got := certName("nats://localhost:4222", "gw.example:6222"); got != "gw.example" {
		t.Fatal(got)
	}
	if got := certName("nats://gw.example:4222", "gw.example:6222"); got != "" {
		t.Fatalf("hostname URL was rewritten to %q", got)
	}
	if got := certName("nats://127.0.0.1:4222", ""); got != "" {
		t.Fatal(got)
	}
}

func TestConnectToLoopbackChecksTheAdvertisedName(t *testing.T) {
	dir := t.TempDir()
	cert := filepath.Join(dir, "nats.crt")
	key := filepath.Join(dir, "nats.key")
	if err := writeDNSCert(cert, key, "gw.example"); err != nil {
		t.Fatal(err)
	}
	auth := Auth{Cert: cert, Key: key, CA: cert}
	ctx := context.Background()
	r, err := Start(ctx, Options{
		NodeID:    "gw.example",
		Listen:    "127.0.0.1",
		Port:      -1,
		StoreDir:  t.TempDir(),
		Memory:    true,
		Quiet:     true,
		Advertise: "gw.example:6222",
		Auth:      auth,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	raw := r.NC.ConnectedUrl()
	st, nc, err := Connect(ctx, raw, auth, "gw.example:6222")
	if err != nil {
		t.Fatalf("connect %s: %v", raw, err)
	}
	nc.Close()
	if st == nil {
		t.Fatal("missing store")
	}
	if _, _, err := Connect(ctx, raw, auth, ""); err == nil || !strings.Contains(err.Error(), "127.0.0.1") {
		t.Fatalf("dial without the advertised name: %v", err)
	}
}

func writeDNSCert(certPath, keyPath, name string) error {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{name},
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return err
	}
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		return err
	}
	k, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return err
	}
	return os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: k}), 0o600)
}
