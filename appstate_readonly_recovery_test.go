package whatsmeow

import (
	"context"
	"errors"
	"testing"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

func TestReadOnlyRecoveryResponseDoesNotInstall(t *testing.T) {
	cli := &Client{Store: &store.Device{AppState: &store.NoopStore{Error: errors.New("live store must not be accessed")}}}
	var id types.MessageID
	response := &recoverySnapshotResponse{CollectionSnapshot: []byte("isolated snapshot")}
	got, err := cli.requestReadOnlyRecovery(context.Background(), func(_ context.Context, requestID types.MessageID) error {
		id = requestID
		if !cli.handleAppStateRecovery(context.Background(), id, []*waE2E.PeerDataOperationRequestResponseMessage_PeerDataOperationResult{{SyncdSnapshotFatalRecoveryResponse: response}}) {
			t.Fatal("response not consumed")
		}
		return nil
	})
	if err != nil || !proto.Equal(got, response) {
		t.Fatalf("response=%v error=%v", got, err)
	}
	if !cli.handleAppStateRecovery(context.Background(), id, nil) {
		t.Fatal("late duplicate escaped read-only path")
	}
	if len(cli.readOnlyRecovery.waiters) != 0 {
		t.Fatal("waiter leaked")
	}
	if cli.consumeReadOnlyRecovery("unrelated", nil) {
		t.Fatal("normal recovery was intercepted")
	}
}

func TestReadOnlyRecoveryTimeoutAndSendFailureReleaseWaiter(t *testing.T) {
	for _, sendFails := range []bool{false, true} {
		t.Run(map[bool]string{false: "timeout", true: "send failure"}[sendFails], func(t *testing.T) {
			cli := &Client{Store: &store.Device{AppState: &store.NoopStore{Error: errors.New("live store must not be accessed")}}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var id types.MessageID
			_, err := cli.requestReadOnlyRecovery(ctx, func(_ context.Context, requestID types.MessageID) error {
				id = requestID
				if sendFails {
					return errors.New("send failed")
				}
				cancel()
				return nil
			})
			if err == nil || len(cli.readOnlyRecovery.waiters) != 0 {
				t.Fatal("expected failure without leaked waiter")
			}
			if !cli.consumeReadOnlyRecovery(id, nil) {
				t.Fatal("late reply could install data")
			}
			if cli.consumeReadOnlyRecovery(types.MessageID(cli.readOnlyRecovery.prefix+"FFFFFFFFFF"), nil) {
				t.Fatal("unissued ID was claimed")
			}
		})
	}
}

func TestReadOnlyRecoveryMalformedReply(t *testing.T) {
	cli := &Client{Store: &store.Device{}}
	_, err := cli.requestReadOnlyRecovery(context.Background(), func(_ context.Context, id types.MessageID) error { cli.consumeReadOnlyRecovery(id, nil); return nil })
	if err == nil {
		t.Fatal("empty response accepted")
	}
}

func TestReadOnlyRecoveryLateReplyAvailableOnNextRead(t *testing.T) {
	cli := &Client{Store: &store.Device{AppState: &store.NoopStore{Error: errors.New("live store must not be accessed")}}}
	ctx, cancel := context.WithCancel(context.Background())
	var id types.MessageID
	_, err := cli.requestReadOnlyRecovery(ctx, func(_ context.Context, requestID types.MessageID) error { id = requestID; cancel(); return nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	response := &recoverySnapshotResponse{CollectionSnapshot: []byte("late response")}
	cli.handleAppStateRecovery(context.Background(), id, []*waE2E.PeerDataOperationRequestResponseMessage_PeerDataOperationResult{{SyncdSnapshotFatalRecoveryResponse: response}})
	got, err := cli.requestReadOnlyRecovery(context.Background(), func(context.Context, types.MessageID) error {
		t.Fatal("late snapshot should be available without resending")
		return nil
	})
	if err != nil || !proto.Equal(got, response) {
		t.Fatalf("late snapshot lost: %v", err)
	}
	cli.consumeReadOnlyRecovery(id, []*waE2E.PeerDataOperationRequestResponseMessage_PeerDataOperationResult{{SyncdSnapshotFatalRecoveryResponse: response}})
	if cli.readOnlyRecovery.latest != nil {
		t.Fatal("duplicate resurrected consumed snapshot")
	}
}
