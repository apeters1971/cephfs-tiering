package backup

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os/exec"
	"regexp"
	"strings"
	"sync"
)

// Command runs hpack or hmerge on PATH.
type Command struct{}

func (Command) Run(ctx context.Context, argv []string) ([]byte, error) {
	return Command{}.RunWatch(ctx, argv, nil)
}

// RunWatch runs argv and calls watch with each new status line. hpack redraws
// its progress bar with carriage returns; those are reported as they change,
// and the returned bytes are the tail of the combined output.
func (Command) RunWatch(ctx context.Context, argv []string, watch func(string)) ([]byte, error) {
	if len(argv) == 0 {
		return nil, fmt.Errorf("empty backup command")
	}
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("%s: %w", argv[0], err)
	}
	var collected tailBuf
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		readStatus(stdout, &collected, watch)
	}()
	go func() {
		defer wg.Done()
		readStatus(stderr, &collected, watch)
	}()
	wg.Wait()
	err = cmd.Wait()
	out := collected.bytes()
	if err != nil {
		msg := out
		if len(msg) > 2000 {
			msg = msg[len(msg)-2000:]
		}
		return out, fmt.Errorf("%s: %w: %s", argv[0], err, bytes.TrimSpace(msg))
	}
	return out, nil
}

// CleanStatus turns one hpack or hmerge write into a single status line.
// Progress bars and their ANSI coloring are dropped. A JSON document, which
// hpack prints at the end with -j, is not a status line.
func CleanStatus(s string) string {
	s = ansiRE.ReplaceAllString(s, "")
	s = strings.ReplaceAll(s, "\x1b", "")
	if i := strings.IndexByte(s, '['); i >= 0 {
		if j := strings.IndexByte(s[i:], ']'); j >= 0 && barOnly(s[i+1:i+j]) {
			s = s[:i] + s[i+j+1:]
		}
	}
	s = strings.Join(strings.Fields(s), " ")
	if s == "" || strings.HasPrefix(s, "{") {
		return ""
	}
	if len(s) > 160 {
		s = s[:160]
	}
	return s
}

var ansiRE = regexp.MustCompile(`\x1b\[[0-9;]*[A-Za-z]`)

func barOnly(s string) bool {
	if strings.TrimSpace(s) == "" {
		return true
	}
	for _, r := range s {
		switch r {
		case ' ', '#', '=', '-', '█', '░', '▓', '▒':
		default:
			return false
		}
	}
	return true
}

func readStatus(r io.Reader, collected *tailBuf, watch func(string)) {
	br := bufio.NewReaderSize(r, 64*1024)
	var cur []byte
	var last string
	flush := func() {
		line := CleanStatus(string(cur))
		cur = cur[:0]
		if line == "" || line == last || watch == nil {
			return
		}
		last = line
		watch(line)
	}
	for {
		b, err := br.ReadByte()
		if err != nil {
			if len(cur) > 0 {
				flush()
			}
			return
		}
		collected.add(b)
		if b == '\n' || b == '\r' {
			flush()
			continue
		}
		cur = append(cur, b)
		if len(cur) > 4096 {
			cur = cur[len(cur)-2048:]
		}
	}
}

// tailBuf keeps the end of a long stream so a final JSON document and an
// error message stay available after hours of progress updates.
type tailBuf struct {
	mu sync.Mutex
	b  []byte
}

func (t *tailBuf) add(b byte) {
	t.mu.Lock()
	t.b = append(t.b, b)
	const max = 256 * 1024
	if len(t.b) > max {
		t.b = append([]byte(nil), t.b[len(t.b)-max:]...)
	}
	t.mu.Unlock()
}

func (t *tailBuf) bytes() []byte {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]byte(nil), t.b...)
}
