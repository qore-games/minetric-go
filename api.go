package minetric

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// ---- partners ---------------------------------------------------------------

// PartnersFeed is the body of GET /v1/partners: a game's active partners and
// sources, and how to show them.
type PartnersFeed struct {
	Game     FeedGame  `json:"game"`
	Partners []Partner `json:"partners"`
	Sources  []Source  `json:"sources"`
}

// FeedGame is the game of a feed.
type FeedGame struct {
	Slug  string   `json:"slug"`
	Hosts []string `json:"hosts"`
	// PartnerHosts are the hosts that take partner subdomains
	// (<slug>.lanternfall.example).
	PartnerHosts []string `json:"partner_hosts"`
}

// Partner is an active partner of the game.
type Partner struct {
	ID   string `json:"id"`
	Slug string `json:"slug"`
	Name string `json:"name"`
	// Hosts are the partner's addresses on this game.
	Hosts []string `json:"hosts"`
	// Code is the partner's creator code on this game; "" for none.
	Code string `json:"code"`
	// Welcome is the partner's welcome gift on this game; nil for none.
	Welcome   *Welcome  `json:"welcome"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Welcome is a partner's welcome gift and how to present it.
type Welcome struct {
	Reward Reward `json:"reward"`
	NPC    *NPC   `json:"npc"`
	// Skin is the creator's skin; nil when they have none.
	Skin *Skin `json:"skin"`
}

// NPC is who hands the gift: a name, lines per locale (each a list of
// messages, each a list of lines; "{player}" is the player's name), and the
// business's other presentation keys ("location"…) in Extra.
type NPC struct {
	Name  string                     `json:"name"`
	Lines map[string][][]string      `json:"lines"`
	Extra map[string]json.RawMessage `json:"-"`
}

// UnmarshalJSON keeps the keys it doesn't name in Extra.
func (n *NPC) UnmarshalJSON(b []byte) error {
	var all map[string]json.RawMessage
	if err := json.Unmarshal(b, &all); err != nil {
		return err
	}
	*n = NPC{}
	if raw, ok := all["name"]; ok {
		if err := json.Unmarshal(raw, &n.Name); err != nil {
			return fmt.Errorf("npc.name: %w", err)
		}
		delete(all, "name")
	}
	if raw, ok := all["lines"]; ok {
		if err := json.Unmarshal(raw, &n.Lines); err != nil {
			return fmt.Errorf("npc.lines: %w", err)
		}
		delete(all, "lines")
	}
	if len(all) > 0 {
		n.Extra = all
	}
	return nil
}

// Skin is a signed skin texture (Minecraft's textures property).
type Skin struct {
	Value     string `json:"value"`
	Signature string `json:"signature"`
}

// Reward is a reward template: what the game gives.
type Reward struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	// Payload is the game's own format, as the business wrote it.
	Payload json.RawMessage `json:"payload"`
}

// Source is a named channel (a server list, ads, a launcher) and its hosts.
type Source struct {
	ID    string   `json:"id"`
	Name  string   `json:"name"`
	Hosts []string `json:"hosts"`
}

// PartnersResponse is what Partners read.
type PartnersResponse struct {
	// NotModified: the feed is the one whose ETag was given; Feed is nil.
	NotModified bool
	// Feed is the new feed (nil when NotModified).
	Feed *PartnersFeed
	// ETag to give the next call.
	ETag string
}

// Partners reads GET /v1/partners: the game's ("" for the client's)
// partners and sources. Give the ETag of the feed you hold (or ""): while it
// is unchanged the answer is NotModified, without a feed. Poll every 30 to
// 60 s. Retried on network errors, 429 and 5xx.
func (c *Client) Partners(ctx context.Context, game, etag string) (*PartnersResponse, error) {
	var header map[string]string
	if etag != "" {
		header = map[string]string{"If-None-Match": etag}
	}
	resp, apiErr := c.do(ctx, http.MethodGet, "/v1/partners"+gameQuery(c.gameOr(game)), nil, header, retryAll)
	if apiErr != nil {
		return nil, apiErr
	}
	switch resp.status {
	case http.StatusNotModified:
		tag := resp.header.Get("ETag")
		if tag == "" {
			tag = etag
		}
		return &PartnersResponse{NotModified: true, ETag: tag}, nil
	case http.StatusOK:
		var feed PartnersFeed
		if err := json.Unmarshal(resp.body, &feed); err != nil {
			return nil, &Error{Status: resp.status, Code: CodeHTTPError, Message: "the partners feed is not readable: " + err.Error(), Err: err}
		}
		return &PartnersResponse{Feed: &feed, ETag: resp.header.Get("ETag")}, nil
	}
	return nil, errorOf(resp)
}

// PartnerForHost is the partner a player joining through rawHost (the
// handshake host, as given to Joined) comes from, nil for none: what the game
// shows at once. Minetric resolves the join again and is the reference (a host
// of a named source is that source's, never a partner's).
func (f *PartnersFeed) PartnerForHost(rawHost string) *Partner {
	host := NormalizeHost(rawHost)
	if host == "" {
		return nil
	}
	for _, source := range f.Sources {
		for _, h := range source.Hosts {
			if h == host {
				return nil
			}
		}
	}
	for i := range f.Partners {
		for _, h := range f.Partners[i].Hosts {
			if h == host {
				return &f.Partners[i]
			}
		}
	}
	return nil
}

var (
	hostLabel   = regexp.MustCompile(`^[a-z0-9_](?:[a-z0-9_-]{0,61}[a-z0-9_])?$`)
	portSuffix  = regexp.MustCompile(`^:\d{1,5}$`)
	portOrEmpty = regexp.MustCompile(`^\d{0,5}$`)
)

// NormalizeHost is the host Minetric reads from a raw handshake host
// (docs/api.md "Attribution of a first join"): what Forge, FML or BungeeCord
// append after a \0 and proxies after a / goes, then the port, IPv6
// brackets and trailing dots, lowercased. "" when it is then not a DNS name
// nor an IP address. Unlike Minetric it doesn't turn internationalized names
// into punycode (no IDNA in the standard library): those give "".
func NormalizeHost(raw string) string {
	host := raw
	if cut := strings.IndexAny(host, "\x00/"); cut >= 0 {
		host = host[:cut]
	}
	host = strings.TrimSpace(host)
	if host == "" {
		return ""
	}
	if strings.HasPrefix(host, "[") {
		end := strings.IndexByte(host, ']')
		if end < 0 {
			return ""
		}
		if rest := host[end+1:]; rest != "" && !portSuffix.MatchString(rest) {
			return ""
		}
		addr, err := netip.ParseAddr(host[1:end])
		if err != nil || !addr.Is6() || addr.Zone() != "" {
			return ""
		}
		return addr.String()
	}
	switch strings.Count(host, ":") {
	case 0:
	case 1:
		name, port, _ := strings.Cut(host, ":")
		if !portOrEmpty.MatchString(port) {
			return ""
		}
		host = name
	default:
		// Several colons and no brackets: a bare IPv6 address, no port possible
		addr, err := netip.ParseAddr(host)
		if err != nil || addr.Zone() != "" {
			return ""
		}
		return addr.String()
	}
	host = strings.ToLower(strings.TrimRight(host, "."))
	if host == "" || len(host) > 253 {
		return ""
	}
	for _, label := range strings.Split(host, ".") {
		if !hostLabel.MatchString(label) {
			return ""
		}
	}
	return host
}

// ---- players ----------------------------------------------------------------

// Qualification is where a player stands with the business's rules.
type Qualification string

const (
	QualificationPending      Qualification = "pending"
	QualificationQualified    Qualification = "qualified"
	QualificationNotQualified Qualification = "not_qualified"
	QualificationRejected     Qualification = "rejected"
	QualificationReview       Qualification = "review"
)

// PlayerState is the body of GET /v1/players/{id}.
type PlayerState struct {
	ID          string    `json:"id"`
	FirstSeenAt time.Time `json:"first_seen_at"`
	// Source is who sent the player; nil when not attributed (yet).
	Source        *PlayerSource `json:"source"`
	Qualification Qualification `json:"qualification"`
	// Welcome is the gift of the player's partner; nil when there is none.
	Welcome *PlayerWelcome `json:"welcome"`
}

// PlayerSource is a player's attribution.
type PlayerSource struct {
	// Kind is partner, list, ads, launcher, social, direct, unsorted or other.
	Kind string `json:"kind"`
	ID   string `json:"id,omitempty"`
	// Name is a named source's (not a partner's).
	Name string `json:"name,omitempty"`
	// Partner is the partner's slug.
	Partner string `json:"partner,omitempty"`
}

// PlayerWelcome is a player's welcome gift.
type PlayerWelcome struct {
	Partner  string `json:"partner"`
	RewardID string `json:"reward_id"`
	Claimed  bool   `json:"claimed"`
}

// Player reads GET /v1/players/{id}: a player's attribution, qualification
// and welcome gift in the game ("" for the client's). A player Minetric hasn't
// seen join yet is an *Error with Code CodeUnknownPlayer (404): their
// player.joined may still be queued. Retried on network errors, 429 and 5xx.
func (c *Client) Player(ctx context.Context, game, id string) (*PlayerState, error) {
	resp, apiErr := c.do(ctx, http.MethodGet, "/v1/players/"+url.PathEscape(id)+gameQuery(c.gameOr(game)), nil, nil, retryAll)
	if apiErr != nil {
		return nil, apiErr
	}
	if resp.status != http.StatusOK {
		return nil, errorOf(resp)
	}
	var state PlayerState
	if err := json.Unmarshal(resp.body, &state); err != nil {
		return nil, &Error{Status: resp.status, Code: CodeHTTPError, Message: "the player is not readable: " + err.Error(), Err: err}
	}
	return &state, nil
}

// ---- claims -----------------------------------------------------------------

// ClaimStatus is how a claim ended.
type ClaimStatus string

const (
	// ClaimClaimed: give the reward now.
	ClaimClaimed ClaimStatus = "claimed"
	// ClaimAlreadyClaimed: it was claimed before; don't give it again.
	ClaimAlreadyClaimed ClaimStatus = "already_claimed"
	// ClaimNoWelcome: the player has no partner, or no gift in this game.
	ClaimNoWelcome ClaimStatus = "no_welcome"
	// ClaimUnknownPlayer: Minetric hasn't seen the player join (yet).
	ClaimUnknownPlayer ClaimStatus = "unknown_player"
)

// ClaimResult is a claim's answer.
type ClaimResult struct {
	Status ClaimStatus
	// Partner is the partner's slug (claimed, and already_claimed when known).
	Partner string
	// Reward is what to give, only when Claimed.
	Reward *Reward
}

// Claim takes the welcome gift of the player's partner in the game ("" for
// the client's), once: give Reward only when Status is ClaimClaimed. It is
// retried on 429 only. On an error the claim may have gone through with its
// answer lost: read Player (Welcome.Claimed) before claiming again, since a
// second claim answers already_claimed.
func (c *Client) Claim(ctx context.Context, game, player string) (*ClaimResult, error) {
	payload, err := json.Marshal(struct {
		Game   string `json:"game,omitempty"`
		Player string `json:"player"`
	}{c.gameOr(game), player})
	if err != nil {
		return nil, err
	}
	resp, apiErr := c.do(ctx, http.MethodPost, "/v1/claims", payload, nil, retryRateLimit)
	if apiErr != nil {
		return nil, apiErr
	}
	if resp.status == http.StatusOK {
		var body struct {
			Partner string `json:"partner"`
			Reward  Reward `json:"reward"`
		}
		if err := json.Unmarshal(resp.body, &body); err != nil {
			return nil, &Error{Status: resp.status, Code: CodeHTTPError, Message: "the claim's answer is not readable: " + err.Error(), Err: err}
		}
		return &ClaimResult{Status: ClaimClaimed, Partner: body.Partner, Reward: &body.Reward}, nil
	}
	apiErr = errorOf(resp)
	switch {
	case resp.status == http.StatusConflict && apiErr.Code == CodeAlreadyClaimed:
		var details struct {
			Partner string `json:"partner"`
		}
		_ = json.Unmarshal(apiErr.Details, &details)
		return &ClaimResult{Status: ClaimAlreadyClaimed, Partner: details.Partner}, nil
	case resp.status == http.StatusNotFound && (apiErr.Code == CodeNoWelcome || apiErr.Code == CodeUnknownPlayer):
		return &ClaimResult{Status: ClaimStatus(apiErr.Code)}, nil
	}
	return nil, apiErr
}

func gameQuery(game string) string {
	if game == "" {
		return ""
	}
	return "?game=" + url.QueryEscape(game)
}
