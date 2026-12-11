package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"

	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waServerSync"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	"go.mau.fi/whatsmeow/store"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// ErrAppStateVersionConflict means the patch must be rebuilt from a fresh read.
var ErrAppStateVersionConflict = errors.New("app state version changed")

// ErrBusinessProfileNotFound means the server returned no business profile.
var ErrBusinessProfileNotFound = errors.New("business profile not found")

// QuickReplyRecord identifies the native record and its mutation format.
type QuickReplyRecord struct {
	ID            string
	ActionVersion int32
	Action        *waSyncAction.QuickReplyAction
}

// QuickReplySnapshot contains the active replies and ID allocation information
// from the regular AppState collection, including IDs of observed tombstones.
type QuickReplySnapshot struct {
	Version         uint64
	Records         map[string]QuickReplyRecord
	HighestID       uint64
	NumericIDs      bool
	ActionVersion   int32
	ObservedRecords bool
}

// FetchQuickReplies reads the authoritative regular snapshot without clearing or
// replacing the session's live AppState tracking store or replaying its events.
func (cli *Client) FetchQuickReplies(ctx context.Context) (*QuickReplySnapshot, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	cli.appStateSyncLock.Lock()
	defer cli.appStateSyncLock.Unlock()

	scratch := &quickReplyMACStore{values: make(map[string][]byte)}
	processor := appstate.NewProcessor(&store.Device{
		AppState:     scratch,
		AppStateKeys: cli.Store.AppStateKeys,
	}, waLog.Noop)
	var state appstate.HashState
	result := &QuickReplySnapshot{Records: make(map[string]QuickReplyRecord), NumericIDs: true}
	for page := 0; page < 64; page++ {
		patches, err := cli.fetchAppStatePatches(ctx, appstate.WAPatchRegular, state.Version, page == 0)
		if err != nil {
			return nil, err
		}
		mutations, next, err := processor.DecodePatches(ctx, patches, state, true)
		if err != nil {
			return nil, err
		}
		for _, mutation := range mutations {
			if len(mutation.Index) != 2 || mutation.Index[0] != appstate.IndexQuickReply || mutation.Index[1] == "" {
				continue
			}
			id := mutation.Index[1]
			result.ObservedRecords = true
			if value, err := strconv.ParseUint(id, 10, 31); err != nil || strconv.FormatUint(value, 10) != id {
				result.NumericIDs = false
			} else if value > result.HighestID {
				result.HighestID = value
			}
			if mutation.Version > 0 {
				result.ActionVersion = mutation.Version
			}
			action := mutation.Action.GetQuickReplyAction()
			if mutation.Operation == waServerSync.SyncdMutation_REMOVE || action == nil || action.GetDeleted() {
				delete(result.Records, id)
			} else {
				result.Records[id] = QuickReplyRecord{ID: id, ActionVersion: mutation.Version, Action: action}
			}
		}
		state = next
		if !patches.HasMorePatches {
			result.Version = state.Version
			return result, nil
		}
	}
	return nil, fmt.Errorf("regular AppState did not finish paging")
}

// NextID allocates within the numeric ID range used by this native collection.
func (snapshot *QuickReplySnapshot) NextID() (string, error) {
	if !snapshot.NumericIDs || snapshot.HighestID >= math.MaxInt32 {
		return "", fmt.Errorf("unsupported quick reply ID range")
	}
	return strconv.FormatUint(snapshot.HighestID+1, 10), nil
}

// SendAppStateAtVersion submits a patch only against the version it was built
// from. A concurrent server update is not retried with the old mutation.
func (cli *Client) SendAppStateAtVersion(ctx context.Context, patch appstate.PatchInfo, expectedVersion uint64) error {
	if cli == nil {
		return ErrClientIsNil
	}
	cli.appStateSyncLock.Lock()
	defer cli.appStateSyncLock.Unlock()
	version, _, err := cli.Store.AppState.GetAppStateVersion(ctx, string(patch.Type))
	if err != nil {
		return err
	}
	if version != expectedVersion {
		return fmt.Errorf("%w: expected %d, got %d", ErrAppStateVersionConflict, expectedVersion, version)
	}
	return cli.sendAppState(ctx, patch, false)
}

type quickReplyMACStore struct {
	store.NoopStore
	values map[string][]byte
}

func (s *quickReplyMACStore) PutAppStateMutationMACs(_ context.Context, _ string, _ uint64, mutations []store.AppStateMutationMAC) error {
	for _, mutation := range mutations {
		s.values[string(mutation.IndexMAC)] = mutation.ValueMAC
	}
	return nil
}

func (s *quickReplyMACStore) DeleteAppStateMutationMACs(_ context.Context, _ string, ids [][]byte) error {
	for _, id := range ids {
		delete(s.values, string(id))
	}
	return nil
}

func (s *quickReplyMACStore) GetAppStateMutationMAC(_ context.Context, _ string, id []byte) ([]byte, error) {
	return s.values[string(id)], nil
}
