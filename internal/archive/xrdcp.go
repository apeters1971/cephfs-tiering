package archive

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
)

// Xrdcp is the XRootD client. Bin defaults to xrdcp on PATH.
// Checksum is an xrdcp checksum type such as adler32. Every transfer then
// compares the checksum at both ends. Empty or "none" skips the check.
type Xrdcp struct {
	Bin      string
	Checksum string
}

func (x Xrdcp) args(src, dst string) []string {
	args := []string{"-f"}
	if x.Checksum != "" && x.Checksum != "none" {
		args = append(args, "--cksum", x.Checksum+":source")
	}
	return append(args, src, dst)
}

func (x Xrdcp) bin() string {
	if x.Bin != "" {
		return x.Bin
	}
	return "xrdcp"
}

func (x Xrdcp) UploadPath(ctx context.Context, remote, path string) error {
	return x.run(ctx, path, remote)
}

func (x Xrdcp) DownloadPath(ctx context.Context, remote, path string) error {
	return x.run(ctx, remote, path)
}

func (x Xrdcp) Upload(ctx context.Context, remote string, r io.Reader) error {
	f, err := os.CreateTemp("", "cephfs-tier-upload-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err := io.Copy(f, r); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return x.UploadPath(ctx, remote, name)
}

func (x Xrdcp) Download(ctx context.Context, remote string) (io.ReadCloser, error) {
	f, err := os.CreateTemp("", "cephfs-tier-download-*")
	if err != nil {
		return nil, err
	}
	name := f.Name()
	_ = f.Close()
	if err := x.DownloadPath(ctx, remote, name); err != nil {
		_ = os.Remove(name)
		return nil, err
	}
	in, err := os.Open(name)
	if err != nil {
		_ = os.Remove(name)
		return nil, err
	}
	return &unlinkOnClose{File: in}, nil
}

func (x Xrdcp) run(ctx context.Context, src, dst string) error {
	cmd := exec.CommandContext(ctx, x.bin(), x.args(src, dst)...)
	env := xrdEnv(os.Environ())
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("xrdcp %s protocol=%s keytab=%s: %w (%s)",
			redactAuthz(dst), envValue(env, "XrdSecPROTOCOL"), envValue(env, "XrdSecSSSKT"),
			err, redactAuthz(string(out)))
	}
	return nil
}

// xrdEnv fills the variables xrdcp needs to stay on SSS. A system service
// has no HOME, so the client looks for /.xrd/sss.keytab, fails that
// protocol, and accepts the next one the server offers, which is unix.
// An empty value is filled in. A value already set by the unit is kept.
func xrdEnv(base []string) []string {
	if envValue(base, "HOME") == "" {
		base = setEnv(base, "HOME", "/root")
	}
	if envValue(base, "XrdSecSSSKT") == "" && envValue(base, "XrdSecsssKT") == "" {
		base = setEnv(base, "XrdSecSSSKT", "/root/.xrd/sss.keytab")
	}
	if envValue(base, "XrdSecPROTOCOL") == "" {
		base = setEnv(base, "XrdSecPROTOCOL", "sss")
	}
	return base
}

func envValue(env []string, key string) string {
	prefix := key + "="
	for _, e := range env {
		if strings.HasPrefix(e, prefix) {
			return e[len(prefix):]
		}
	}
	return ""
}

func setEnv(env []string, key, val string) []string {
	prefix := key + "="
	for i, e := range env {
		if strings.HasPrefix(e, prefix) {
			env[i] = prefix + val
			return env
		}
	}
	return append(env, prefix+val)
}

// redactAuthz hides the cold-storage token in errors. xrdcp is given the
// URL with ?authz= set, and the process log must not keep that value.
func redactAuthz(s string) string {
	var b strings.Builder
	rest := s
	for {
		i := strings.Index(rest, "authz=")
		if i < 0 {
			b.WriteString(rest)
			return b.String()
		}
		b.WriteString(rest[:i])
		b.WriteString("authz=REDACTED")
		rest = rest[i+len("authz="):]
		for len(rest) > 0 && rest[0] != '&' && rest[0] != ' ' && rest[0] != '\n' && rest[0] != ')' {
			rest = rest[1:]
		}
	}
}

type unlinkOnClose struct{ *os.File }

func (u *unlinkOnClose) Close() error {
	name := u.Name()
	err := u.File.Close()
	_ = os.Remove(name)
	return err
}
