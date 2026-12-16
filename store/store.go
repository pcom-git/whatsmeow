// Copyright (c) 2025 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Package store contains interfaces for storing data needed for WhatsApp multidevice.
package store

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"
	waLog "go.mau.fi/whatsmeow/util/log"
)

type IdentityStore interface {
	PutIdentity(ctx context.Context, address string, key [32]byte) error
	DeleteAllIdentities(ctx context.Context, phone string) error
	DeleteIdentity(ctx context.Context, address string) error
	IsTrustedIdentity(ctx context.Context, address string, key [32]byte) (bool, error)
}

type SessionStore interface {
	GetSession(ctx context.Context, address string) ([]byte, error)
	HasSession(ctx context.Context, address string) (bool, error)
	GetManySessions(ctx context.Context, addresses []string) (map[string][]byte, error)
	PutSession(ctx context.Context, address string, session []byte) error
	PutManySessions(ctx context.Context, sessions map[string][]byte) error
	DeleteAllSessions(ctx context.Context, phone string) error
	DeleteSession(ctx context.Context, address string) error
	MigratePNToLID(ctx context.Context, pn, lid types.JID) error
}

type PreKeyStore interface {
	GetOrGenPreKeys(ctx context.Context, count uint32) ([]*keys.PreKey, error)
	GenOnePreKey(ctx context.Context) (*keys.PreKey, error)
	GetPreKey(ctx context.Context, id uint32) (*keys.PreKey, error)
	RemovePreKey(ctx context.Context, id uint32) error
	MarkPreKeysAsUploaded(ctx context.Context, upToID uint32) error
	UploadedPreKeyCount(ctx context.Context) (int, error)
}

const (
	PreKeyIDMin       uint32 = 1
	PreKeyIDMax       uint32 = 16_777_214
	PreKeyServerIDMin uint32 = PreKeyIDMin
	PreKeyServerIDMax uint32 = 16_000_000
	PreKeyRetryIDMin  uint32 = PreKeyServerIDMax + 1
	PreKeyRetryIDMax  uint32 = PreKeyIDMax
)

// PreKeySyncStore is an optional extension for reconciling the server's prekey
// inventory after the caller has confirmed an inconsistency. Existing private
// keys must never be renamed to a different server ID or re-published.
// Existing PreKeyStore implementations do not need to implement this interface.
type PreKeySyncStore interface {
	// PreKeyIDs lists every existing ordinary prekey, including pending keys.
	// Retry-only prekeys are excluded from server inventory reconciliation.
	PreKeyIDs(ctx context.Context) ([]uint32, error)
	UploadedPreKeyIDs(ctx context.Context) ([]uint32, error)
	MarkPreKeysAsUploadedIDs(ctx context.Context, ids []uint32) error
	// SyncUploadedPreKeyIDs keeps only existing ordinary prekeys whose IDs are
	// in ids, marks them uploaded, and deletes other ordinary prekeys. Retry-only
	// keys are excluded. It must not create or rename missing private keys.
	SyncUploadedPreKeyIDs(ctx context.Context, ids []uint32) error
	// ClearPreKeys deletes all ordinary and retry-only one-time prekeys for this
	// device. Identity keys, signed prekeys and Signal sessions are not affected.
	ClearPreKeys(ctx context.Context) error
}

// PreKeyPruneStore is an optional extension for deleting previously observed
// uploaded ordinary prekeys after a confirmed server inventory check.
type PreKeyPruneStore interface {
	UploadedPreKeyFingerprints(ctx context.Context) (map[uint32][32]byte, error)
	// PruneUploadedPreKeys only deletes listed IDs whose uploaded key still
	// matches the fingerprint returned by UploadedPreKeyFingerprints.
	PruneUploadedPreKeys(ctx context.Context, candidates map[uint32][32]byte) error
}

type SenderKeyStore interface {
	PutSenderKey(ctx context.Context, group, user string, session []byte) error
	GetSenderKey(ctx context.Context, group, user string) ([]byte, error)
}

type AppStateSyncKey struct {
	Data        []byte
	Fingerprint []byte
	Timestamp   int64
}

type AppStateSyncKeyStore interface {
	PutAppStateSyncKey(ctx context.Context, id []byte, key AppStateSyncKey) error
	GetAppStateSyncKey(ctx context.Context, id []byte) (*AppStateSyncKey, error)
	GetLatestAppStateSyncKeyID(ctx context.Context) ([]byte, error)
	GetAllAppStateSyncKeys(ctx context.Context) ([]*AppStateSyncKey, error)
}

type AppStateMutationMAC struct {
	IndexMAC []byte
	ValueMAC []byte
}

type AppStateStore interface {
	PutAppStateVersion(ctx context.Context, name string, version uint64, hash [128]byte) error
	GetAppStateVersion(ctx context.Context, name string) (uint64, [128]byte, error)
	DeleteAppStateVersion(ctx context.Context, name string) error

	PutAppStateMutationMACs(ctx context.Context, name string, version uint64, mutations []AppStateMutationMAC) error
	DeleteAppStateMutationMACs(ctx context.Context, name string, indexMACs [][]byte) error
	GetAppStateMutationMAC(ctx context.Context, name string, indexMAC []byte) (valueMAC []byte, err error)
}

type ContactEntry struct {
	JID          types.JID
	FirstName    string
	FullName     string
	IsAddContact bool
}

func (ce ContactEntry) GetMassInsertValues() [4]any {
	return [...]any{ce.JID.String(), ce.FirstName, ce.FullName, ce.IsAddContact}
}

type RedactedPhoneEntry struct {
	JID           types.JID
	RedactedPhone string
}

func (rpe RedactedPhoneEntry) GetMassInsertValues() [2]any {
	return [...]any{rpe.JID.String(), rpe.RedactedPhone}
}

type ContactListPageOptions struct {
	Page     int
	PageSize int
	Keyword  string
}

type ContactListPageEntry struct {
	JID  types.JID
	LID  types.JID
	Info types.ContactInfo
}

type ContactListPage struct {
	List       []ContactListPageEntry
	Page       int
	PageSize   int
	Total      int
	TotalPages int
	HasMore    bool
}

type ContactStore interface {
	PutPushName(ctx context.Context, user types.JID, pushName string) (bool, string, error)
	PutBusinessName(ctx context.Context, user types.JID, businessName string) (bool, string, error)
	PutContactName(ctx context.Context, user types.JID, firstName, fullName string, isAddContact bool) error
	PutAllContactNames(ctx context.Context, contacts []ContactEntry) error
	PutManyRedactedPhones(ctx context.Context, entries []RedactedPhoneEntry) error
	GetContact(ctx context.Context, user types.JID) (types.ContactInfo, error)
	GetAllContacts(ctx context.Context) (map[types.JID]types.ContactInfo, error)
	GetContactListPage(ctx context.Context, options ContactListPageOptions) (ContactListPage, error)
}

type GroupListPageOptions struct {
	Page        int
	PageSize    int
	Keyword     string
	IncludeLeft bool
}

type GroupListPageEntry struct {
	GroupID                       string
	OwnerJID                      string
	Name                          string
	Topic                         string
	IsLocked                      bool
	IsAnnounce                    bool
	IsEphemeral                   bool
	DisappearingTimer             uint32
	IsIncognito                   bool
	IsParent                      bool
	DefaultMembershipApprovalMode string
	LinkedParentID                string
	IsDefaultSubGroup             bool
	IsJoinApprovalRequired        bool
	ParticipantCount              int
	MemberAddMode                 types.GroupMemberAddMode
	Suspended                     bool
	LastSyncAt                    time.Time
}

type GroupListPage struct {
	List       []GroupListPageEntry
	Page       int
	PageSize   int
	Total      int
	TotalPages int
	HasMore    bool
}

type GroupMemberListPageOptions struct {
	GroupJID types.JID
	Page     int
	PageSize int
	Status   string
	Role     string
	Keyword  string
}

type GroupMemberListPageEntry struct {
	JID          string
	PhoneNumber  string
	LID          string
	DisplayName  string
	IsAdmin      bool
	IsSuperAdmin bool
	Status       string
}

type GroupMemberListPage struct {
	List       []GroupMemberListPageEntry
	Page       int
	PageSize   int
	Total      int
	TotalPages int
	HasMore    bool
}

const (
	LabelChatTypeContact = "contact"
	LabelChatTypeGroup   = "group"
	LabelChatTypeUnknown = "unknown"

	LabelSourceAssociation = "label_jid"
	LabelSourceFavorites   = "favorites"

	LabelTypeFavorites int32 = 3
)

type LabelInfo struct {
	LabelID       string
	Name          string
	Type          int32
	Color         int32
	PredefinedID  int32
	Deleted       bool
	IsActive      bool
	OrderIndex    int32
	IsImmutable   bool
	MuteEndTimeMS int64
	IsPending     bool
	LastEventTime time.Time
	FromFullSync  bool
	MemberCount   *int
	RawAction     string
}

type LabelMemberInfo struct {
	LabelID       string
	ChatJID       types.JID
	ChatType      string
	DisplayName   string
	Labeled       bool
	Source        string
	LastEventTime time.Time
	FromFullSync  bool
	RawAction     string
}

type LabelListPageOptions struct {
	Page            int
	PageSize        int
	IncludeDeleted  bool
	IncludeInactive bool
	Type            *int32
	IncludeCounts   bool
}

type LabelListPage struct {
	List       []LabelInfo
	Page       int
	PageSize   int
	Total      int
	TotalPages int
	HasMore    bool
}

type LabelMemberListPageOptions struct {
	Page             int
	PageSize         int
	ChatType         string
	IncludeUnlabeled bool
}

type LabelMemberListPage struct {
	List       []LabelMemberInfo
	Page       int
	PageSize   int
	Total      int
	TotalPages int
	HasMore    bool
}

type LabelStore interface {
	PutLabel(ctx context.Context, label LabelInfo) error
	PutLabelMember(ctx context.Context, member LabelMemberInfo) error
	ReplaceFavoriteMembers(ctx context.Context, members []types.JID, ts time.Time, fromFullSync bool) error
	GetLabels(ctx context.Context, options LabelListPageOptions) (LabelListPage, error)
	GetLabelMembers(ctx context.Context, labelID string, options LabelMemberListPageOptions) (LabelMemberListPage, error)
}

// FavoriteMemberStore can report committed changes while replacing a favorites snapshot.
// Label stores without this optional capability still receive the full snapshot.
type FavoriteMemberStore interface {
	ReplaceFavoriteMembersWithChanges(ctx context.Context, members []types.JID, ts time.Time, fromFullSync bool) ([]LabelMemberInfo, error)
}

func LabelChatTypeForJID(jid types.JID) string {
	switch jid.Server {
	case types.GroupServer:
		return LabelChatTypeGroup
	case types.DefaultUserServer, types.HiddenUserServer:
		return LabelChatTypeContact
	default:
		return LabelChatTypeUnknown
	}
}

type GroupInfoEvent struct {
	JID       types.JID
	Sender    *types.JID
	SenderPN  *types.JID
	Timestamp time.Time

	Name                   *types.GroupName
	Topic                  *types.GroupTopic
	Locked                 *types.GroupLocked
	Announce               *types.GroupAnnounce
	Ephemeral              *types.GroupEphemeral
	MembershipApprovalMode *types.GroupMembershipApprovalMode
	Delete                 *types.GroupDelete

	ParticipantVersionID string
	Join                 []types.JID
	Leave                []types.JID
	Promote              []types.JID
	Demote               []types.JID
	Suspended            bool
	Unsuspended          bool
}

type GroupStore interface {
	PutJoinedGroupsSnapshot(ctx context.Context, groups []*types.GroupInfo, syncedAt time.Time) error
	PutGroupInfoSnapshot(ctx context.Context, group *types.GroupInfo, syncedAt time.Time) error
	PutGroupInfoEvent(ctx context.Context, evt *GroupInfoEvent) error
	GetGroupListPage(ctx context.Context, options GroupListPageOptions) (GroupListPage, error)
	GetGroup(ctx context.Context, groupJID types.JID) (*GroupListPageEntry, error)
	GetGroupMemberListPage(ctx context.Context, options GroupMemberListPageOptions) (GroupMemberListPage, error)
}

// GroupSendPermission is the locally stored projection used to decide whether
// the current account may post a new message to a group. StateKnown is false
// when the group/member snapshot has not been initialized completely.
type GroupSendPermission struct {
	StateKnown   bool
	IsJoined     bool
	IsAnnounce   bool
	IsMember     bool
	IsAdmin      bool
	IsSuperAdmin bool
	Suspended    bool
	LastSyncAt   time.Time
}

// GroupPermissionStore is an optional extension implemented by stores that
// persist group metadata and membership. Keeping it separate from GroupStore
// avoids breaking third-party GroupStore implementations.
type GroupPermissionStore interface {
	GetGroupSendPermission(ctx context.Context, groupJID, ownPN, ownLID types.JID) (*GroupSendPermission, error)
}

var MutedForever = time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)

type ChatSettingsStore interface {
	PutMutedUntil(ctx context.Context, chat types.JID, mutedUntil time.Time) error
	PutPinned(ctx context.Context, chat types.JID, pinned bool) error
	PutArchived(ctx context.Context, chat types.JID, archived bool) error
	PutWASARootSecretID(ctx context.Context, chat types.JID, id types.MessageID) error
	GetWASARootSecretID(ctx context.Context, chat types.JID) (types.MessageID, error)
	GetChatSettings(ctx context.Context, chat types.JID) (types.LocalChatSettings, error)
}

type DeviceContainer interface {
	PutDevice(ctx context.Context, store *Device) error
	DeleteDevice(ctx context.Context, store *Device) error
}

type MessageSecretInsert struct {
	Chat   types.JID
	Sender types.JID
	ID     types.MessageID
	Secret []byte
}

type MsgSecretStore interface {
	PutMessageSecrets(ctx context.Context, inserts []MessageSecretInsert) error
	PutMessageSecret(ctx context.Context, chat, sender types.JID, id types.MessageID, secret []byte) error
	GetMessageSecret(ctx context.Context, chat, sender types.JID, id types.MessageID) ([]byte, types.JID, error)
}

type PrivacyToken struct {
	User            types.JID
	Token           []byte
	Timestamp       time.Time
	SenderTimestamp time.Time
}

type PrivacyTokenStore interface {
	PutPrivacyTokens(ctx context.Context, tokens ...PrivacyToken) error
	GetPrivacyToken(ctx context.Context, user types.JID) (*PrivacyToken, error)
	DeleteExpiredPrivacyTokens(ctx context.Context, cutoff time.Time) (int64, error)
}

type NCTSaltStore interface {
	PutNCTSalt(ctx context.Context, salt []byte) error
	GetNCTSalt(ctx context.Context) ([]byte, error)
	DeleteNCTSalt(ctx context.Context) error
}

type BufferedEvent struct {
	Plaintext  []byte
	InsertTime time.Time
	ServerTime time.Time
}

type EventBuffer interface {
	GetBufferedEvent(ctx context.Context, ciphertextHash [32]byte) (*BufferedEvent, error)
	PutBufferedEvent(ctx context.Context, ciphertextHash [32]byte, plaintext []byte, serverTimestamp time.Time) error
	DoDecryptionTxn(ctx context.Context, fn func(context.Context) error) error
	ClearBufferedEventPlaintext(ctx context.Context, ciphertextHash [32]byte) error
	DeleteOldBufferedHashes(ctx context.Context) error

	GetOutgoingEvent(ctx context.Context, chatJID, altChatJID types.JID, id types.MessageID) (string, []byte, error)
	AddOutgoingEvent(ctx context.Context, chatJID types.JID, id types.MessageID, format string, plaintext []byte) error
	DeleteOldOutgoingEvents(ctx context.Context) error
}

type LIDMapping struct {
	LID types.JID
	PN  types.JID
}

func (lm LIDMapping) GetMassInsertValues() [2]any {
	return [...]any{lm.LID.User, lm.PN.User}
}

type LIDStore interface {
	PutManyLIDMappings(ctx context.Context, mappings []LIDMapping) error
	PutLIDMapping(ctx context.Context, lid, jid types.JID) error
	GetPNForLID(ctx context.Context, lid types.JID) (types.JID, error)
	GetLIDForPN(ctx context.Context, pn types.JID) (types.JID, error)
	GetManyLIDsForPNs(ctx context.Context, pns []types.JID) (map[types.JID]types.JID, error)
}

type AllSessionSpecificStores interface {
	IdentityStore
	SessionStore
	PreKeyStore
	SenderKeyStore
	AppStateSyncKeyStore
	AppStateStore
	ContactStore
	GroupStore
	LabelStore
	ChatSettingsStore
	MsgSecretStore
	PrivacyTokenStore
	NCTSaltStore
	EventBuffer
}

type AllGlobalStores interface {
	LIDStore
}

type AllStores interface {
	AllSessionSpecificStores
	AllGlobalStores
}

type Device struct {
	Log waLog.Logger

	NoiseKey       *keys.KeyPair
	IdentityKey    *keys.KeyPair
	SignedPreKey   *keys.PreKey
	RegistrationID uint32
	AdvSecretKey   []byte

	ID  *types.JID
	LID types.JID

	Account      *waAdv.ADVSignedDeviceIdentity
	Platform     string
	BusinessName string
	PushName     string

	LIDMigrationTimestamp int64
	CompanionMetaNonce    string

	FacebookUUID uuid.UUID

	Initialized   bool
	Deleted       bool
	Identities    IdentityStore
	Sessions      SessionStore
	PreKeys       PreKeyStore
	SenderKeys    SenderKeyStore
	AppStateKeys  AppStateSyncKeyStore
	AppState      AppStateStore
	Contacts      ContactStore
	Groups        GroupStore
	Labels        LabelStore
	ChatSettings  ChatSettingsStore
	MsgSecrets    MsgSecretStore
	PrivacyTokens PrivacyTokenStore
	NCTSalt       NCTSaltStore
	EventBuffer   EventBuffer
	LIDs          LIDStore
	Container     DeviceContainer
}

func (device *Device) GetJID() types.JID {
	if device == nil {
		return types.EmptyJID
	}
	id := device.ID
	if id == nil {
		return types.EmptyJID
	}
	return *id
}

func (device *Device) GetLID() types.JID {
	if device == nil {
		return types.EmptyJID
	}
	return device.LID
}

var ErrDeviceDeleted = errors.New("invalid use of deleted device")

func (device *Device) Save(ctx context.Context) error {
	if device.Deleted {
		return ErrDeviceDeleted
	}
	return device.Container.PutDevice(ctx, device)
}

func (device *Device) Delete(ctx context.Context) error {
	if device.Deleted {
		return nil
	}
	err := device.Container.DeleteDevice(ctx, device)
	if err != nil {
		return err
	}
	device.ID = nil
	device.LID = types.EmptyJID
	device.Deleted = true
	device.SetAllStores(&NoopStore{ErrDeviceDeleted})
	return nil
}

func (device *Device) SetAllStores(store AllSessionSpecificStores) {
	device.Identities = store
	device.Sessions = store
	device.PreKeys = store
	device.SenderKeys = store
	device.AppStateKeys = store
	device.AppState = store
	device.Contacts = store
	device.Groups = store
	device.Labels = store
	device.ChatSettings = store
	device.MsgSecrets = store
	device.PrivacyTokens = store
	device.NCTSalt = store
	device.EventBuffer = store
}

func (device *Device) GetAltJID(ctx context.Context, jid types.JID) (types.JID, error) {
	if device == nil {
		return types.EmptyJID, nil
	} else if jid.Server == types.DefaultUserServer {
		return device.LIDs.GetLIDForPN(ctx, jid)
	} else if jid.Server == types.HiddenUserServer {
		return device.LIDs.GetPNForLID(ctx, jid)
	} else {
		return types.EmptyJID, nil
	}
}
