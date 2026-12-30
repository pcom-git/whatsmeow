package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

type recoverySnapshotResponse = waE2E.PeerDataOperationRequestResponseMessage_PeerDataOperationResult_SyncDSnapshotFatalRecoveryResponse

// AppStateRecoverySnapshot is emitted for a newly matched read-only recovery
// response. Snapshot must be validated by the consumer before use. Client ties
// the response to the exact client that issued the request.
type AppStateRecoverySnapshot struct {
	Client     *Client
	Account    string
	RequestID  types.MessageID
	Snapshot   *recoverySnapshotResponse
	ReceivedAt time.Time
}

// A per-client ID namespace keeps late and duplicate replies read-only after
// their waiter is gone, without retaining unbounded tombstones.
type readOnlyRecoveryRequests struct {
	mu             sync.Mutex
	prefix         string
	account        string
	sequence       uint64
	waiters        map[types.MessageID]chan *recoverySnapshotResponse
	latest         *recoverySnapshotResponse
	latestSequence uint64
	latestAt       time.Time
}

// RequestAppStateRecoverySnapshot requests a primary-device snapshot without
// installing it or dispatching its mutations. The caller must validate the
// returned snapshot before using it. Set a deadline on ctx.
func (cli *Client) RequestAppStateRecoverySnapshot(ctx context.Context, name appstate.WAPatchName) (*recoverySnapshotResponse, error) {
	if cli == nil || cli.Store == nil || cli.Store.ID == nil {
		return nil, ErrNotLoggedIn
	}
	if name != appstate.WAPatchRegular {
		return nil, errors.New("read-only recovery only supports regular")
	}
	return cli.requestReadOnlyRecovery(ctx, func(ctx context.Context, id types.MessageID) error {
		_, err := cli.SendMessage(ctx, cli.Store.ID.ToNonAD(), BuildAppStateRecoveryRequest(name), SendRequestExtra{ID: id, Peer: true})
		return err
	})
}

func (cli *Client) requestReadOnlyRecovery(ctx context.Context, send func(context.Context, types.MessageID) error) (*recoverySnapshotResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r := &cli.readOnlyRecovery
	r.mu.Lock()
	if cli.Store != nil && cli.Store.ID != nil {
		account := cli.Store.ID.String()
		if r.account != "" && r.account != account {
			r.mu.Unlock()
			return nil, errors.New("read-only recovery client account changed")
		}
		r.account = account
	}
	// A phone may answer after the HTTP caller has timed out. Keep at most one
	// bounded, recent response for the next read, never install it automatically.
	if r.latest != nil && time.Since(r.latestAt) < 30*time.Minute {
		result := r.latest
		r.latest = nil
		r.mu.Unlock()
		return result, nil
	}
	r.latest = nil
	if r.prefix == "" {
		r.prefix = cli.GenerateMessageID()[:12]
		r.waiters = make(map[types.MessageID]chan *recoverySnapshotResponse)
	}
	if r.sequence == 0xffffffffff {
		r.mu.Unlock()
		return nil, errors.New("read-only recovery request ID space exhausted")
	}
	r.sequence++
	sequence := r.sequence
	id := types.MessageID(fmt.Sprintf("%s%010X", r.prefix, r.sequence))
	ch := make(chan *recoverySnapshotResponse, 1)
	r.waiters[id] = ch
	r.mu.Unlock()
	defer func() { r.mu.Lock(); delete(r.waiters, id); r.mu.Unlock() }()
	if cli.Log != nil {
		cli.Log.Infof("ReadOnlyRecovery request_id=%s stage=send", id)
	}
	if err := send(ctx, id); err != nil {
		if cli.Log != nil {
			cli.Log.Warnf("ReadOnlyRecovery request_id=%s stage=send_failed error=%v", id, err)
		}
		return nil, err
	}
	if cli.Log != nil {
		cli.Log.Infof("ReadOnlyRecovery request_id=%s stage=server_ack", id)
	}
	select {
	case result := <-ch:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if result == nil {
			return nil, errors.New("primary device returned no recovery snapshot")
		}
		r.mu.Lock()
		if r.latestSequence == sequence {
			r.latest = nil
		}
		r.mu.Unlock()
		return result, nil
	case <-ctx.Done():
		if cli.Log != nil {
			cli.Log.Infof("ReadOnlyRecovery request_id=%s stage=wait_ended error=%v", id, ctx.Err())
		}
		return nil, ctx.Err()
	}
}

// Called only after the existing self-message/primary-device authentication
// checks in processProtocolParts. Unrelated recovery replies use the old path.
func (cli *Client) consumeReadOnlyRecovery(id types.MessageID, results []*waE2E.PeerDataOperationRequestResponseMessage_PeerDataOperationResult) bool {
	r := &cli.readOnlyRecovery
	r.mu.Lock()
	var event *AppStateRecoverySnapshot
	defer func() {
		r.mu.Unlock()
		if event != nil {
			if cli.Log != nil {
				cli.Log.Infof("ReadOnlyRecovery request_id=%s stage=received bytes=%d", id, len(event.Snapshot.GetCollectionSnapshot()))
			}
			cli.dispatchEvent(event)
		}
	}()
	if r.prefix == "" || len(id) != 22 || !strings.HasPrefix(id, r.prefix) {
		return false
	}
	seq, err := strconv.ParseUint(id[12:], 16, 40)
	if err != nil || seq == 0 || seq > r.sequence {
		return false
	}
	var result *recoverySnapshotResponse
	if len(results) == 1 && results[0].GetSyncdSnapshotFatalRecoveryResponse() != nil && len(results[0].GetSyncdSnapshotFatalRecoveryResponse().GetCollectionSnapshot()) <= 16<<20 {
		result = proto.Clone(results[0].GetSyncdSnapshotFatalRecoveryResponse()).(*recoverySnapshotResponse)
	}
	if result != nil && seq > r.latestSequence {
		r.latest = result
		r.latestSequence = seq
		r.latestAt = time.Now()
		event = &AppStateRecoverySnapshot{Client: cli, Account: r.account, RequestID: id, Snapshot: proto.Clone(result).(*recoverySnapshotResponse), ReceivedAt: r.latestAt}
	}
	if ch := r.waiters[id]; ch != nil {
		select {
		case ch <- result:
		default:
		}
	}
	return true
}
