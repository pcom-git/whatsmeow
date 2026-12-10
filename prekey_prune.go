// Copyright (c) 2026 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"slices"
	"time"

	"go.mau.fi/whatsmeow/socket"
	"go.mau.fi/whatsmeow/store"
)

const preKeyPruneDelay = 5 * time.Minute

type preKeyPruneState struct {
	batch *preKeyPruneBatch // guarded by preKeyHealthLock
}

type preKeyPruneBatch struct {
	socket     *socket.NoiseSocket
	ctx        context.Context
	cancel     context.CancelFunc
	candidates map[uint32]preKeyPruneCandidate
}

type preKeyPruneCandidate struct {
	fingerprint [32]byte
	deleteAfter time.Time
}

func (cli *Client) preKeySocket() *socket.NoiseSocket {
	cli.socketLock.RLock()
	defer cli.socketLock.RUnlock()
	if cli.socket != nil && cli.socket.IsConnected() && cli.IsLoggedIn() {
		return cli.socket
	}
	return nil
}

// The server can stop listing a key as soon as it has been distributed,
// before the ciphertext is delivered. Keep that key in the regular store
// until a later snapshot confirms the same key is still absent.
func (cli *Client) observePreKeyPrune(ctx context.Context, connection *socket.NoiseSocket, ids []uint32) {
	pruneStore, ok := cli.Store.PreKeys.(store.PreKeyPruneStore)
	if !ok || connection == nil || cli.preKeySocket() != connection || connection.Context().Err() != nil {
		return
	}
	fingerprints, err := pruneStore.UploadedPreKeyFingerprints(ctx)
	if err != nil {
		cli.Log.Warnf("Failed to read local prekeys for delayed pruning: %v", err)
		return
	}
	batch := cli.preKeyPrune.batch
	if batch != nil && batch.socket != connection {
		cli.cancelPreKeyPrune()
		batch = nil
	}
	if batch != nil {
		batch.observe(time.Now(), ids, fingerprints)
		if len(batch.candidates) == 0 {
			cli.cancelPreKeyPrune()
		}
		return
	}
	batch = &preKeyPruneBatch{socket: connection, candidates: make(map[uint32]preKeyPruneCandidate)}
	batch.observe(time.Now(), ids, fingerprints)
	if len(batch.candidates) != 0 {
		batch.ctx, batch.cancel = context.WithCancel(connection.Context())
		cli.preKeyPrune.batch = batch
		go cli.runPreKeyPrune(batch)
	}
}

func (batch *preKeyPruneBatch) observe(now time.Time, ids []uint32, fingerprints map[uint32][32]byte) {
	for id, candidate := range batch.candidates {
		current, exists := fingerprints[id]
		_, listed := slices.BinarySearch(ids, id)
		if !exists || current != candidate.fingerprint || listed {
			delete(batch.candidates, id)
		}
	}
	for id, fingerprint := range fingerprints {
		_, listed := slices.BinarySearch(ids, id)
		if _, queued := batch.candidates[id]; !queued && !listed {
			batch.candidates[id] = preKeyPruneCandidate{fingerprint: fingerprint, deleteAfter: now.Add(preKeyPruneDelay)}
		}
	}
}

func (cli *Client) cancelPreKeyPrune() {
	if batch := cli.preKeyPrune.batch; batch != nil {
		cli.preKeyPrune.batch = nil
		batch.cancel()
	}
}

func (batch *preKeyPruneBatch) takeDue(now time.Time) (due map[uint32][32]byte, next time.Time) {
	for id, candidate := range batch.candidates {
		if !candidate.deleteAfter.After(now) {
			if due == nil {
				due = make(map[uint32][32]byte)
			}
			due[id] = candidate.fingerprint
			delete(batch.candidates, id)
		} else if next.IsZero() || candidate.deleteAfter.Before(next) {
			next = candidate.deleteAfter
		}
	}
	return
}

func (cli *Client) runPreKeyPrune(batch *preKeyPruneBatch) {
	defer func() {
		_ = cli.preKeyHealthLock.Lock(context.Background())
		if cli.preKeyPrune.batch == batch {
			cli.cancelPreKeyPrune()
		}
		cli.preKeyHealthLock.Unlock()
	}()
	for {
		if err := cli.preKeyHealthLock.Lock(batch.ctx); err != nil {
			return
		}
		if cli.preKeyPrune.batch != batch || batch.ctx.Err() != nil {
			cli.preKeyHealthLock.Unlock()
			return
		}
		due, next := batch.takeDue(time.Now())
		if len(due) > 0 {
			if err := cli.confirmPreKeyPrune(batch, due); err != nil && batch.ctx.Err() == nil {
				cli.Log.Warnf("Failed to confirm delayed prekey pruning: %v", err)
			}
		}
		if next.IsZero() {
			cli.cancelPreKeyPrune()
		}
		cli.preKeyHealthLock.Unlock()
		if next.IsZero() {
			return
		}
		timer := time.NewTimer(time.Until(next))
		select {
		case <-batch.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (cli *Client) confirmPreKeyPrune(batch *preKeyPruneBatch, due map[uint32][32]byte) error {
	ctx, cancel := context.WithTimeout(batch.ctx, preKeyHealthTimeout)
	defer cancel()
	if err := cli.uploadPreKeysLock.Lock(ctx); err != nil {
		return err
	}
	defer cli.uploadPreKeysLock.Unlock()
	if cli.preKeySocket() != batch.socket {
		return nil
	}
	if err := validateLocalPreKeys(cli.Store); err != nil {
		return err
	}
	digest, err := getServerPreKeyDigest(ctx, cli.sendIQ)
	if err != nil || len(digest.PreKeyIDs) == 0 {
		return err
	}
	if problem, err := cli.preKeyDigestProblem(ctx, digest); err != nil || problem != "" {
		return err
	}
	for _, id := range digest.PreKeyIDs {
		delete(due, id)
		delete(batch.candidates, id)
	}
	if len(due) == 0 {
		return nil
	}
	pruneStore, ok := cli.Store.PreKeys.(store.PreKeyPruneStore)
	if !ok {
		return nil
	}
	// Serialize the short local transaction with socket replacement. The IQ
	// above runs outside this lock and uses the original socket's context.
	cli.socketLock.RLock()
	defer cli.socketLock.RUnlock()
	if cli.socket != batch.socket || !batch.socket.IsConnected() || !cli.IsLoggedIn() || ctx.Err() != nil {
		return nil
	}
	return pruneStore.PruneUploadedPreKeys(ctx, due)
}
