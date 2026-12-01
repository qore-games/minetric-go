package minetric

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"time"
)

// The events a game sends (POST /v1/events) and its history (POST
// /v1/import), as the app's Zod schemas define them (shared/events.ts):
// written by hand, the wire format is theirs.

// EventType is an event's `type`.
type EventType string

const (
	TypePlayerJoined    EventType = "player.joined"
	TypePlayerSession   EventType = "player.session"
	TypePlayerMilestone EventType = "player.milestone"
	TypePlayerSurvey    EventType = "player.survey"
	TypePurchase        EventType = "purchase"
	TypePurchaseStatus  EventType = "purchase.status"
)

// Auth says whether a joining account was checked with its platform.
type Auth string

const (
	AuthAuthenticated Auth = "authenticated"
	AuthOffline       Auth = "offline"
	AuthUnknown       Auth = "unknown"
)

// PaymentStatus is a purchase's status.
type PaymentStatus string

const (
	PaymentPaid       PaymentStatus = "paid"
	PaymentRefunded   PaymentStatus = "refunded"
	PaymentChargeback PaymentStatus = "chargeback"
	PaymentDisputed   PaymentStatus = "disputed"
)

// Player is the game's own player: a Minecraft UUID with dashes, a Steam id,
// an account id (1 to 128 characters).
type Player struct {
	ID   string `json:"id"`
	Name string `json:"name,omitempty"`
}

// Event is one event. The builders (Joined, Session, Purchase…) fill Type
// and Data; Track fills ID (a random one) and At (now) when left empty.
type Event struct {
	// ID is unique in the business, 1 to 128 printable ASCII characters
	// without spaces: sending it again is a no-op, so retries never count
	// twice. Give your own (WithID) when the same fact may be sent twice from
	// different places or runs: a webhook redelivered, an import run again.
	ID     string    `json:"id"`
	Type   EventType `json:"type"`
	At     time.Time `json:"at"`
	Player Player    `json:"player"`
	// Data is the type's data (JoinedData, SessionData…) or raw JSON; once
	// queued, a json.RawMessage.
	Data any `json:"data"`
	// Game is the game's slug, sent as the batch's `game` (events of one
	// call are of one game); empty for the client's.
	Game string `json:"-"`
}

// WithID gives the event its id (see Event.ID).
func (e Event) WithID(id string) Event {
	e.ID = id
	return e
}

// WithAt says when it happened (at most 15 minutes ahead of Minetric's clock).
func (e Event) WithAt(at time.Time) Event {
	e.At = at
	return e
}

// WithGame sends it for another game than the client's.
func (e Event) WithGame(game string) Event {
	e.Game = game
	return e
}

// UnmarshalJSON keeps `data` as raw JSON, so a batch read back from a Store
// is sent exactly as it was saved.
func (e *Event) UnmarshalJSON(b []byte) error {
	var wire struct {
		ID     string          `json:"id"`
		Type   EventType       `json:"type"`
		At     time.Time       `json:"at"`
		Player Player          `json:"player"`
		Data   json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(b, &wire); err != nil {
		return err
	}
	*e = Event{ID: wire.ID, Type: wire.Type, At: wire.At, Player: wire.Player, Data: wire.Data, Game: e.Game}
	return nil
}

// NewEventID makes a random event id ("evt_" and a UUID), as Track does.
func NewEventID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return "evt_" + h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

// ---- data per type ----------------------------------------------------------

// JoinedData is a player.joined: a join, which creates the player on their
// first and attributes them.
type JoinedData struct {
	// Host is the raw handshake host, as the player typed it: Minetric strips
	// the port, trailing dots and what Forge, FML, BungeeCord or TCPShield
	// append.
	Host string `json:"host"`
	// IP is the player's IPv4 or IPv6 address, hashed on arrival.
	IP string `json:"ip"`
	// Auth defaults to unknown.
	Auth Auth `json:"auth,omitempty"`
	// Client is the client or launcher when known ("fabric", "lunar").
	Client string `json:"client,omitempty"`
}

// SessionData is a player.session: a play session.
type SessionData struct {
	StartedAt time.Time `json:"started_at"`
	EndedAt   time.Time `json:"ended_at"`
	// ActiveSeconds is the time not idle, at most the session's length; nil
	// when unknown (the whole session counts). Seconds makes one.
	ActiveSeconds *int64 `json:"active_seconds,omitempty"`
}

// Seconds is a duration in whole seconds, for SessionData.ActiveSeconds.
func Seconds(d time.Duration) *int64 {
	seconds := int64(d / time.Second)
	return &seconds
}

// MilestoneData is a player.milestone.
type MilestoneData struct {
	// Key is the milestone, matched exactly ("tutorial_done"): letters,
	// digits and _ . : -
	Key string `json:"key"`
}

// SurveyData is a player.survey: a "Who sent you?" answer, exactly one of
// Partner (a slug) or Source (a source's id).
type SurveyData struct {
	Partner string `json:"partner,omitempty"`
	Source  string `json:"source,omitempty"`
}

// Product is what a purchase line bought. Category is the studio's word for
// what it is ("rank", "pass", "cosmetic"), what the Sales page groups by.
type Product struct {
	ID       string `json:"id"`
	Name     string `json:"name,omitempty"`
	Category string `json:"category,omitempty"`
}

// PurchaseData is a purchase: one line of a transaction. Amounts are minor
// units (1299 = 12.99), never negative: refunds are a status.
type PurchaseData struct {
	// Provider is the store ("tebex", "centapp", any name; lowercased).
	Provider    string `json:"provider"`
	Transaction string `json:"transaction"`
	// Line is the line within the transaction ("1" and 1 are the same line):
	// with Provider and Transaction it identifies the purchase.
	Line    string  `json:"line"`
	Product Product `json:"product"`
	// Gross is the amount paid, tax included; with Premium, the price in the
	// premium currency's units.
	Gross int64 `json:"gross"`
	// Tax is the tax included in Gross (0 with Premium).
	Tax int64 `json:"tax"`
	// Currency is ISO 4217 ("EUR"); with Premium, the premium currency's
	// code ("gems").
	Currency string `json:"currency"`
	// Premium is a line paid in the game's premium currency (gems): counted
	// as spent, never as revenue, and it books nothing.
	Premium bool `json:"premium,omitempty"`
	// Code is the creator code used, if any.
	Code string `json:"code,omitempty"`
	// Status defaults to paid.
	Status PaymentStatus `json:"status,omitempty"`
}

// PurchaseStatusData is a purchase.status: a purchase's new status, which
// books reversals.
type PurchaseStatusData struct {
	Provider    string        `json:"provider"`
	Transaction string        `json:"transaction"`
	Line        string        `json:"line"`
	Status      PaymentStatus `json:"status"`
}

// ImportJoinedData is a player.joined of /v1/import: Host or Attribution is
// required, IP is optional (hashed, never looked up).
type ImportJoinedData struct {
	Host        string       `json:"host,omitempty"`
	IP          string       `json:"ip,omitempty"`
	Auth        Auth         `json:"auth,omitempty"`
	Client      string       `json:"client,omitempty"`
	Attribution *Attribution `json:"attribution,omitempty"`
}

// Attribution is who sent an imported player, instead of resolving their
// host: exactly one of its fields (PartnerAttribution, SourceAttribution,
// NoAttribution).
type Attribution struct {
	Partner string `json:"partner,omitempty"`
	Source  string `json:"source,omitempty"`
	None    bool   `json:"none,omitempty"`
}

// PartnerAttribution attributes an imported player to a partner (its slug).
func PartnerAttribution(slug string) *Attribution { return &Attribution{Partner: slug} }

// SourceAttribution attributes an imported player to a source (its id).
func SourceAttribution(id string) *Attribution { return &Attribution{Source: id} }

// NoAttribution imports a player nobody sent.
func NoAttribution() *Attribution { return &Attribution{None: true} }

// SessionTotalData is an imported player's playtime when their sessions
// weren't kept (a player.session of /v1/import).
type SessionTotalData struct {
	TotalActiveSeconds int64        `json:"total_active_seconds"`
	Sessions           int64        `json:"sessions,omitempty"`
	Days               []SessionDay `json:"days,omitempty"`
}

// SessionDay is one day of an imported playtime.
type SessionDay struct {
	// Day is a date, "2025-03-14".
	Day           string `json:"day"`
	ActiveSeconds int64  `json:"active_seconds"`
	Sessions      int64  `json:"sessions,omitempty"`
}

// ---- builders ---------------------------------------------------------------

// Joined is a player.joined (at: now, unless WithAt).
func Joined(player Player, data JoinedData) Event {
	return Event{Type: TypePlayerJoined, Player: player, Data: data}
}

// Session is a player.session, at its end.
func Session(player Player, data SessionData) Event {
	data.StartedAt = utcMillis(data.StartedAt)
	data.EndedAt = utcMillis(data.EndedAt)
	return Event{Type: TypePlayerSession, At: data.EndedAt, Player: player, Data: data}
}

// Milestone is a player.milestone.
func Milestone(player Player, key string) Event {
	return Event{Type: TypePlayerMilestone, Player: player, Data: MilestoneData{Key: key}}
}

// SurveyPartner is a player.survey naming a partner (its slug).
func SurveyPartner(player Player, slug string) Event {
	return Event{Type: TypePlayerSurvey, Player: player, Data: SurveyData{Partner: slug}}
}

// SurveySource is a player.survey naming a source (its id).
func SurveySource(player Player, sourceID string) Event {
	return Event{Type: TypePlayerSurvey, Player: player, Data: SurveyData{Source: sourceID}}
}

// Purchase is a purchase (at: now, unless WithAt: give the store's time).
func Purchase(player Player, data PurchaseData) Event {
	return Event{Type: TypePurchase, Player: player, Data: data}
}

// PurchaseStatus is a purchase.status.
func PurchaseStatus(player Player, data PurchaseStatusData) Event {
	return Event{Type: TypePurchaseStatus, Player: player, Data: data}
}

// ImportedJoin is a player.joined for Import: the first join of a player of
// the past, with its host or its Attribution (give its time WithAt).
func ImportedJoin(player Player, data ImportJoinedData) Event {
	return Event{Type: TypePlayerJoined, Player: player, Data: data}
}

// ImportedPlaytime is a player.session for Import: a player's total
// playtime when their sessions weren't kept.
func ImportedPlaytime(player Player, data SessionTotalData) Event {
	return Event{Type: TypePlayerSession, Player: player, Data: data}
}

func utcMillis(t time.Time) time.Time {
	if t.IsZero() {
		return t
	}
	return t.UTC().Truncate(time.Millisecond)
}
