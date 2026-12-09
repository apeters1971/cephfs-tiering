package natsstore

import (
	"errors"
	"testing"

	"github.com/nats-io/nats.go"

	"cephfs-tiering/internal/store"
)

func TestMapErrMarksAMissingLeaderUnavailable(t *testing.T) {
	err := mapErr(nats.ErrNoResponders)
	if !errors.Is(err, store.ErrUnavailable) {
		t.Fatal(err)
	}
	if !errors.Is(mapErr(nats.ErrTimeout), store.ErrUnavailable) {
		t.Fatal("timeout")
	}
}
