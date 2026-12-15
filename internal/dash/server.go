package dash

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	_ "embed"
	"encoding/json"
	"html"
	"log/slog"
	"net"
	"net/http"
	"time"

	"cephfs-tiering/internal/config"
	"cephfs-tiering/internal/control"
	"cephfs-tiering/internal/store"
	"cephfs-tiering/internal/version"
)

//go:embed page.html
var pageHTML []byte

const defaultPassword = "adminsecret"

// Start serves the dashboard over HTTPS until ctx is cancelled.
// The returned address is the bound host:port.
func Start(ctx context.Context, cfg config.Config, st store.Store, log *slog.Logger) (string, error) {
	if log == nil {
		log = slog.Default()
	}
	if cfg.Dashboard.Password == defaultPassword {
		log.Warn("dashboard password is still the default", "user", cfg.Dashboard.User)
	}
	cert, err := EnsureCert(cfg.Dashboard.Cert, cfg.Dashboard.Key, cfg.NodeID)
	if err != nil {
		return "", err
	}
	h := &handler{node: cfg.NodeID, store: st, cfg: cfg, log: log}
	srv := &http.Server{
		Addr:    cfg.Dashboard.Listen,
		Handler: basicAuth(cfg.Dashboard.User, cfg.Dashboard.Password, h),
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
		},
		ReadHeaderTimeout: 5 * time.Second,
	}
	ln, err := net.Listen("tcp", cfg.Dashboard.Listen)
	if err != nil {
		return "", err
	}
	addr := ln.Addr().String()
	log.Info("dashboard", "url", "https://"+addr, "user", cfg.Dashboard.User, "version", version.String())
	go func() {
		<-ctx.Done()
		shut, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shut)
	}()
	go func() {
		if err := srv.ServeTLS(ln, "", ""); err != nil && err != http.ErrServerClosed {
			log.Error("dashboard", "err", err)
		}
	}()
	return addr, nil
}

type handler struct {
	node  string
	store store.Store
	cfg   config.Config
	log   *slog.Logger
}

// page stamps the running version into the header before the browser
// fetches /api/config.
func page() []byte {
	return bytes.ReplaceAll(pageHTML, []byte("__CT_VERSION__"), []byte(html.EscapeString(version.String())))
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/api/stats":
		h.stats(w, r)
	case "/api/config":
		h.showConfig(w, r)
	case "/api/control":
		h.updateControl(w, r)
	case "/":
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(page())
	default:
		http.NotFound(w, r)
	}
}

func (h *handler) showConfig(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(Describe(h.cfg))
}

func (h *handler) updateControl(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		TierPaused   *bool `json:"tier_paused"`
		BackupPaused *bool `json:"backup_paused"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<12))
	if err := dec.Decode(&body); err != nil || (body.TierPaused == nil && body.BackupPaused == nil) {
		http.Error(w, "tier_paused or backup_paused is required", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	st, err := control.Apply(ctx, h.store, h.node, time.Now(), control.Patch{
		TierPaused:   body.TierPaused,
		BackupPaused: body.BackupPaused,
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	log := h.log
	if log == nil {
		log = slog.Default()
	}
	log.Info("cluster control", "tier_paused", st.TierPaused, "backup_paused", st.BackupPaused, "by", h.node)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(ControlView(st))
}

func (h *handler) stats(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	view, err := Snapshot(ctx, h.node, h.store)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	view.Backup.Keep = h.cfg.Backup.Keep
	if view.Backup.Keep < 1 {
		view.Backup.Keep = 30
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(view)
}

func basicAuth(user, password string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		if !ok || !same(u, user) || !same(p, password) {
			w.Header().Set("WWW-Authenticate", `Basic realm="cephfs-tiering"`)
			http.Error(w, "authentication required", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func same(a, b string) bool {
	da := sha256.Sum256([]byte(a))
	db := sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(da[:], db[:]) == 1
}
