package whatsmeow

import (
	"context"
	"errors"
	"testing"

	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/store"
)

type quickReplyVersionStore struct {
	store.NoopStore
	version uint64
}

func (s *quickReplyVersionStore) GetAppStateVersion(context.Context, string) (uint64, [128]byte, error) {
	return s.version, [128]byte{}, nil
}

func TestQuickReplyStaleVersionStopsBeforeNetwork(t *testing.T) {
	client := &Client{Store: &store.Device{AppState: &quickReplyVersionStore{version: 12}}}
	err := client.SendAppStateAtVersion(context.Background(), appstate.PatchInfo{Type: appstate.WAPatchRegular}, 11)
	if !errors.Is(err, ErrAppStateVersionConflict) {
		t.Fatalf("stale record must be rejected before submitting: %v", err)
	}
}

func TestQuickReplyIDAllocationIncludesDeletedHighWatermark(t *testing.T) {
	snapshot := &QuickReplySnapshot{
		NumericIDs: true,
		HighestID:  12,
		Records:    map[string]QuickReplyRecord{"3": {ID: "3"}},
	}
	id, err := snapshot.NextID()
	if err != nil || id != "13" {
		t.Fatalf("must allocate above observed deleted records: id=%q err=%v", id, err)
	}
	snapshot.NumericIDs = false
	if _, err := snapshot.NextID(); err == nil {
		t.Fatal("unknown native ID format must not be guessed")
	}
}
