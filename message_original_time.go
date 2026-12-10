// Copyright (c) 2026
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"container/list"
	"sync"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

const (
	originalMessageTimeRetention = 24 * time.Hour
	maxOriginalMessageTimes      = 1024
)

type originalMessageTime struct {
	key       messageRetryKey
	timestamp time.Time
	expiresAt time.Time
}

// originalMessageTimeCache remembers the first observed eligible packet.
// A zero timestamp records that the first observed packet was already a retry.
type originalMessageTimeCache struct {
	mu      sync.Mutex
	entries map[messageRetryKey]*list.Element
	order   list.List
}

func (c *originalMessageTimeCache) observe(key messageRetryKey, timestamp, now time.Time) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	for first := c.order.Front(); first != nil && !now.Before(first.Value.(originalMessageTime).expiresAt); first = c.order.Front() {
		c.remove(first)
	}
	if current := c.entries[key]; current != nil {
		entry := current.Value.(originalMessageTime)
		if now.Before(entry.expiresAt) {
			return entry.timestamp
		}
		c.remove(current)
	}
	if c.entries == nil {
		c.entries = make(map[messageRetryKey]*list.Element)
	} else if len(c.entries) >= maxOriginalMessageTimes {
		c.remove(c.order.Front())
	}
	entry := originalMessageTime{key: key, timestamp: timestamp, expiresAt: now.Add(originalMessageTimeRetention)}
	c.entries[key] = c.order.PushBack(entry)
	return timestamp
}

func (c *originalMessageTimeCache) remove(element *list.Element) {
	delete(c.entries, element.Value.(originalMessageTime).key)
	c.order.Remove(element)
}

func tracksOriginalMessageTime(info *types.MessageInfo) bool {
	if info.StanzaTag != "message" || info.IsFromMe || info.IsGroup || info.Edit != types.EditAttributeEmpty ||
		info.Category == "peer" || (info.Type != "text" && info.Type != "media") {
		return false
	}
	switch info.Sender.Server {
	case types.DefaultUserServer, types.HiddenUserServer:
		return info.ID != "" && info.Sender.User != "" && !info.Sender.IsBot() && info.Chat == info.Sender.ToNonAD()
	default:
		return false
	}
}

func (cli *Client) rememberFailedMessageTime(info *types.MessageInfo, encAttrs *waBinary.AttrUtility) {
	if !tracksOriginalMessageTime(info) {
		return
	}
	count, valid := encAttrs.GetInt64("count", false)
	_, hasCount := encAttrs.Attrs["count"]
	if (hasCount && !valid) || count < 0 {
		return
	}
	key := messageRetryKeyFromInfo(info)
	now := time.Now()
	if count > 0 {
		cli.originalMessageTimes.observe(key, time.Time{}, now)
		return
	}
	if info.Timestamp.Unix() <= 0 {
		return
	}
	cli.messageRetriesLock.Lock()
	_, seenRetry := cli.messageRetryStates[key]
	seenRetry = seenRetry || cli.messageRetries[key] > 0
	cli.messageRetriesLock.Unlock()
	if !seenRetry {
		cli.originalMessageTimes.observe(key, info.Timestamp, now)
	}
}

func (cli *Client) restoreRetriedMessageTime(evt *events.Message) {
	if evt.RetryCount <= 0 || !tracksOriginalMessageTime(&evt.Info) ||
		evt.IsEdit || evt.IsBotInvoke || evt.IsEphemeral || evt.IsViewOnce || evt.Info.DeviceSentMeta != nil ||
		evt.Message.GetProtocolMessage() != nil || evt.Message.GetSenderKeyDistributionMessage() != nil {
		return
	}
	key := messageRetryKeyFromInfo(&evt.Info)
	original := cli.originalMessageTimes.observe(key, time.Time{}, time.Now())
	if !original.IsZero() && original.Before(evt.Info.Timestamp) {
		evt.Info.Timestamp = original
	}
}
