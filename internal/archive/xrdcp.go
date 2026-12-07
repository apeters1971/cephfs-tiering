package archive

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
)

// Xrdcp is the XRootD client. Bin defaults to xrdcp on PATH.
type Xrdcp struct {
	Bin string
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
	cmd := exec.CommandContext(ctx, x.bin(), "-f", src, dst)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("xrdcp %s: %w (%s)", dst, err, out)
	}
	return nil
}

type unlinkOnClose struct{ *os.File }

func (u *unlinkOnClose) Close() error {
	name := u.Name()
	err := u.File.Close()
	_ = os.Remove(name)
	return err
}
