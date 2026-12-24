package traderspost

import (
	"encoding/json"
	"slices"
)

// streamAccess is which accounts the gateway has said may be streamed, so that an account it took away is not asked for again: it
// refuses a whole subscribe that names one, and that would end the stream. Only the goroutine that serves the socket uses it.
type streamAccess struct {
	// open are the modes of each account that may be streamed now.
	open map[string]map[TradingMode]bool
	// listed are the modes of each account a hello or an access.changed ever listed: what the gateway never listed is left to it to
	// refuse.
	listed map[string]map[TradingMode]bool
}

func record(accounts *map[string]map[TradingMode]bool, id string, mode TradingMode) {
	if *accounts == nil {
		*accounts = map[string]map[TradingMode]bool{}
	}
	if (*accounts)[id] == nil {
		(*accounts)[id] = map[TradingMode]bool{}
	}
	(*accounts)[id][mode] = true
}

// gone says whether what the selector names was listed and is no longer: the account in its mode, or in any mode when it names none.
// The gateway narrows each account by mode, so a selector with one is refused once that mode is taken away.
func (a *streamAccess) gone(account StreamAccountSelector) bool {
	id := account.ConnectionAccountID
	if account.Mode != nil {
		return a.listed[id][*account.Mode] && !a.open[id][*account.Mode]
	}
	return len(a.listed[id]) > 0 && len(a.open[id]) == 0
}

// greeted takes the accounts of a hello and answers what they leave out of those listed before.
func (a *streamAccess) greeted(accounts []StreamAccount) func(StreamAccountSelector) bool {
	a.open = nil
	for _, account := range accounts {
		record(&a.open, account.ConnectionAccountID, account.Mode)
		record(&a.listed, account.ConnectionAccountID, account.Mode)
	}
	return a.gone
}

// changed takes an access.changed and answers what it took away.
func (a *streamAccess) changed(message *AccessChangedMessage) func(StreamAccountSelector) bool {
	type account struct {
		ID   string      `json:"connection_account_id"`
		Mode TradingMode `json:"mode"`
	}
	read := func(raw json.RawMessage) (found account) {
		_ = json.Unmarshal(raw, &found)
		return found
	}
	for _, raw := range message.Added {
		if added := read(raw); added.ID != "" {
			record(&a.open, added.ID, added.Mode)
			record(&a.listed, added.ID, added.Mode)
		}
	}
	taken := map[string]bool{}
	for _, raw := range message.Removed {
		if removed := read(raw); removed.ID != "" {
			record(&a.listed, removed.ID, removed.Mode)
			delete(a.open[removed.ID], removed.Mode)
			taken[removed.ID] = true
		}
	}
	return func(selector StreamAccountSelector) bool {
		return taken[selector.ConnectionAccountID] && a.gone(selector)
	}
}

// withoutAccounts takes what is gone out of the subscription, on a copy: the caller's list is not touched. over says that
// neither an account nor a source is left, so there is nothing to subscribe to: an empty list is refused, and none means every account.
func withoutAccounts(sub StreamSubscription, gone func(StreamAccountSelector) bool) (narrowed StreamSubscription, changed, over bool) {
	kept := slices.DeleteFunc(slices.Clone(sub.Accounts), gone)
	if len(kept) == len(sub.Accounts) {
		return sub, false, false
	}
	switch {
	case len(kept) > 0:
		sub.Accounts = kept
	case len(sub.Sources) > 0:
		sub.Accounts = nil
	default:
		return sub, true, true
	}
	return sub, true, false
}

// narrow applies withoutAccounts to each subscription the filter takes, and answers those it changed and those nothing is left of.
func (s *Stream) narrow(gone func(StreamAccountSelector) bool, which func(*streamSub) bool) (changed, over map[*streamSub]bool) {
	changed, over = map[*streamSub]bool{}, map[*streamSub]bool{}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, entry := range s.subs {
		if entry.removed || !which(entry) {
			continue
		}
		narrowed, differs, nothing := withoutAccounts(entry.sub, gone)
		if nothing {
			over[entry] = true
		} else if differs {
			entry.sub, changed[entry] = narrowed, true
		}
	}
	return changed, over
}
