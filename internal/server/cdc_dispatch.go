package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/supabase-community/go-realtime/internal/auth"
	"github.com/supabase-community/go-realtime/internal/cdc"
	filterexpr "github.com/supabase-community/go-realtime/internal/filter"
	"github.com/supabase-community/go-realtime/internal/hub"
	"github.com/supabase-community/go-realtime/internal/tenantdb"
)

// cdcMember is one channel's postgres_changes subscriptions, registered with
// the CDC manager as a member of the server's dispatch group.
type cdcMember struct {
	c  *client
	ch *channel
}

// cdcIdentitiesPerAuthorization bounds one authorization transaction, so a
// tenant with many subscribers is authorized in several bounded round trips
// rather than one that could outlive its timeout and replay forever.
const cdcIdentitiesPerAuthorization = 64

func isDatabaseBroadcastInsert(change cdc.Change) bool {
	return change.Schema == "realtime" && (change.Table == "messages" || strings.HasPrefix(change.Table, "messages_")) && change.EventType == "INSERT"
}

func subscribesTo(subscriptions []postgresChange, change cdc.Change) bool {
	for _, sub := range subscriptions {
		if matchChange(sub, change) {
			return true
		}
	}
	return false
}

type liveCDCMember struct {
	c      *client
	ch     *channel
	claims auth.Claims
}

// liveCDCMembers returns the members whose channel is still joined and has
// postgres_changes subscriptions, with the claims each currently holds.
func liveCDCMembers(members []any) []liveCDCMember {
	live := make([]liveCDCMember, 0, len(members))
	for _, raw := range members {
		member, ok := raw.(*cdcMember)
		if !ok || len(member.ch.postgres) == 0 {
			continue
		}
		member.c.mu.RLock()
		current := member.c.channels[member.ch.sub.Topic] == member.ch
		claims := member.ch.claims
		member.c.mu.RUnlock()
		if current {
			live = append(live, liveCDCMember{c: member.c, ch: member.ch, claims: claims})
		}
	}
	return live
}

// streamResetMessage is what a postgres_changes subscriber is told when its
// tenant's stream restarted past changes it had not delivered. Why (which slot,
// PostgreSQL's invalidation reason) is in the server log, not sent to clients.
const streamResetMessage = "PostgreSQL changes may have been lost: the replication stream was reset"

// StreamReset implements cdc.Group: every joined channel with postgres_changes
// subscriptions gets a system message with status error, the same way a
// failed subscription is reported, so that an application can refetch what it
// may have missed instead of silently staying out of date.
func (s *Server) StreamReset(tenantID, reason string, members []any) {
	live := liveCDCMembers(members)
	s.metric.RecordCDCStage("stream_reset", 1)
	slog.Warn("notifying subscribers of a PostgreSQL changes stream reset", "tenant", tenantID, "reason", reason, "channels", len(live))
	for _, member := range live {
		member.c.system(member.ch.sub.Topic, "postgres_changes", "error", streamResetMessage)
	}
}

type cdcPlan struct {
	member     liveCDCMember
	candidates []int // indexes into the batch that some subscription of the channel asks for
}

type filterRef struct{ plan, candidate, sub int }

// DispatchGroup implements cdc.Group. One call covers every local
// postgres_changes subscription of a tenant for one change batch:
//   - a change no subscription of a channel asks for (event, schema, table)
//     is dropped for that channel before any database work;
//   - column privileges and RLS are evaluated for all subscribers together
//     (tenantdb.AuthorizeChangesBatch) instead of one transaction each;
//   - typed filters are evaluated in one round trip (tenantdb.MatchFilters);
//   - visible changes are enqueued for each subscriber in commit order.
//
// It returns an error, so that the stream replays from its last acknowledged
// commit, only when authorization or filtering could not be evaluated.
func (s *Server) DispatchGroup(tenantID string, changes []cdc.Change, members []any) error {
	ordinary := make([]cdc.Change, 0, len(changes))
	for _, change := range changes {
		// Database Broadcast fans out once per node through the observer.
		if !isDatabaseBroadcastInsert(change) {
			ordinary = append(ordinary, change)
		}
	}
	if len(ordinary) == 0 {
		return nil
	}
	live := liveCDCMembers(members)
	if len(live) == 0 {
		return nil
	}
	s.metric.RecordCDCStage("subscriber_received", len(ordinary)*len(live))

	plans := make([]cdcPlan, 0, len(live))
	skipped := 0
	for _, member := range live {
		var candidates []int
		for index, change := range ordinary {
			if subscribesTo(member.ch.postgres, change) {
				candidates = append(candidates, index)
			} else {
				skipped++
			}
		}
		if len(candidates) > 0 {
			plans = append(plans, cdcPlan{member: member, candidates: candidates})
		}
	}
	s.metric.RecordCDCStage("subscriber_prefiltered", skipped)
	if len(plans) == 0 {
		return nil
	}

	accesses, err := s.authorizeCDCPlans(tenantID, ordinary, plans)
	if err != nil {
		return err
	}
	matched, err := s.matchCDCFilters(tenantID, ordinary, plans, accesses)
	if err != nil {
		return err
	}

	type deliveryGroup struct {
		data cdc.Change
		ids  []uint32
	}
	type sizeKey struct{ index, limit int }
	tooLarge := map[sizeKey]bool{}
	for pi, plan := range plans {
		c, ch := plan.member.c, plan.member.ch
		limit := pollMaxRecordBytes(c.tenant)
		for ci, index := range plan.candidates {
			access := accesses[pi][ci]
			if !access.Visible {
				continue
			}
			c.mu.RLock()
			current := c.channels[ch.sub.Topic] == ch
			c.mu.RUnlock()
			if !current {
				break
			}
			change := ordinary[index]
			groups := make(map[string]*deliveryGroup)
			order := make([]string, 0, len(ch.postgres))
			for si, sub := range ch.postgres {
				if !matchChange(sub, change) {
					continue
				}
				if sub.Filter != "" && !matched[filterRef{pi, ci, si}] {
					continue
				}
				keyBytes, _ := json.Marshal(sub.Select)
				key := string(keyBytes)
				group := groups[key]
				if group == nil {
					size := sizeKey{index, limit}
					large, known := tooLarge[size]
					if !known {
						large = changeExceedsMaxRecordBytes(change, limit)
						tooLarge[size] = large
					}
					group = &deliveryGroup{data: projectChange(change, sub.Select, access, large)}
					groups[key] = group
					order = append(order, key)
				}
				group.ids = append(group.ids, sub.ID)
			}
			totalSubscriptions := 0
			for _, key := range order {
				totalSubscriptions += len(groups[key].ids)
			}
			if totalSubscriptions == 0 {
				continue
			}
			limitCtx, limitCancel := context.WithTimeout(context.Background(), 2*time.Second)
			allowed := s.allowRate(limitCtx, c.tenant.ExternalID, "db_events", c.tenant.MaxEventsPerSecond, totalSubscriptions, eventRatePeriod, s.limits.dbEvent(c.tenant.ExternalID))
			limitCancel()
			if !allowed {
				s.metric.RecordCDCStage("rate_limited", totalSubscriptions)
				s.metric.RecordError(c.tenant.ExternalID, "DatabaseChangesRateLimit")
				continue
			}
			for _, key := range order {
				group := groups[key]
				payload := map[string]any{"data": group.data, "ids": group.ids}
				frame := protocolMessage(ch.sub.Topic, "postgres_changes", payload)
				s.metric.RecordDBEvent(c.tenant.ExternalID)
				if c.enqueue(hub.Delivery{Text: ptrFrame(frame)}) {
					s.metric.RecordCDCStage("subscriber_enqueued", len(group.ids))
				} else {
					s.metric.RecordCDCStage("enqueue_failed", len(group.ids))
				}
			}
		}
	}
	return nil
}

// authorizeCDCPlans evaluates every plan's candidate changes, in bounded
// groups of subscribers per authorization transaction.
func (s *Server) authorizeCDCPlans(tenantID string, ordinary []cdc.Change, plans []cdcPlan) ([][]tenantdb.ChangeAccess, error) {
	requests := make([]tenantdb.ChangeAuthorization, len(ordinary))
	for index, change := range ordinary {
		requests[index] = tenantdb.ChangeAuthorization{Schema: change.Schema, Table: change.Table, Event: change.EventType, Record: change.New, OldRecord: change.Old, Xid: change.Xid}
	}
	t := plans[0].member.c.tenant
	accesses := make([][]tenantdb.ChangeAccess, len(plans))
	for start := 0; start < len(plans); start += cdcIdentitiesPerAuthorization {
		end := min(start+cdcIdentitiesPerAuthorization, len(plans))
		identities := make([]tenantdb.ChangeIdentity, 0, end-start)
		wanted := make([][]int, 0, end-start)
		pairs := 0
		for _, plan := range plans[start:end] {
			identities = append(identities, tenantdb.ChangeIdentity{Claims: plan.member.claims, Headers: plan.member.c.headers})
			wanted = append(wanted, plan.candidates)
			pairs += len(plan.candidates)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		result, err := s.tenantDB.AuthorizeChangesBatch(ctx, t, requests, identities, wanted)
		cancel()
		if err != nil {
			s.metric.RecordCDCStage("authorization_error", pairs)
			slog.Warn("postgres change batch authorization failed", "tenant", tenantID, "changes", len(ordinary), "subscribers", len(identities), "error", err)
			return nil, fmt.Errorf("authorize postgres change batch: %w", err)
		}
		copy(accesses[start:end], result)
	}
	visible, retried, recovered, total := 0, 0, 0, 0
	for _, row := range accesses {
		for _, access := range row {
			total++
			if access.Visible {
				visible++
			}
			if access.RLSRetried {
				retried++
			}
			if access.RLSRecovered {
				recovered++
			}
		}
	}
	s.metric.RecordCDCStage("rls_retried", retried)
	s.metric.RecordCDCStage("rls_recovered", recovered)
	s.metric.RecordCDCStage("rls_visible", visible)
	s.metric.RecordCDCStage("rls_hidden", total-visible)
	if len(ordinary) > 1 {
		slog.Debug("postgres change batch authorized", "tenant", tenantID, "changes", len(ordinary), "subscribers", len(plans), "visible", visible)
	}
	return accesses, nil
}

// matchCDCFilters evaluates the typed filters of the subscriptions that would
// receive a visible change. A subscription whose filter names a column the
// change lacks, or whose type is unknown, does not match.
func (s *Server) matchCDCFilters(tenantID string, ordinary []cdc.Change, plans []cdcPlan, accesses [][]tenantdb.ChangeAccess) (map[filterRef]bool, error) {
	matched := map[filterRef]bool{}
	var checks []tenantdb.FilterCheck
	var refs []filterRef
	var refChecks [][]int
	checkIndex := map[string]int{}
	parsed := map[string][]filterexpr.Expression{}
	for pi, plan := range plans {
		for ci, index := range plan.candidates {
			access := accesses[pi][ci]
			if !access.Visible {
				continue
			}
			change := ordinary[index]
			for si, sub := range plan.member.ch.postgres {
				if sub.Filter == "" || !matchChange(sub, change) {
					continue
				}
				expressions, ok := parsed[sub.Filter]
				if !ok {
					var err error
					if expressions, err = filterexpr.Parse(sub.Filter); err != nil {
						slog.Warn("postgres change filter failed", "tenant", tenantID, "schema", change.Schema, "table", change.Table, "filter", sub.Filter, "error", err)
						return nil, fmt.Errorf("match postgres change filter: %w", err)
					}
					parsed[sub.Filter] = expressions
				}
				ref := filterRef{pi, ci, si}
				ids := make([]int, 0, len(expressions))
				possible := true
				for _, expression := range expressions {
					value, ok := change.New[expression.Column]
					if !ok {
						value, ok = change.Old[expression.Column]
					}
					typeName := access.ColumnTypes[expression.Column]
					if !ok || typeName == "" {
						possible = false
						break
					}
					check := tenantdb.FilterCheck{Expression: expression, TypeName: typeName, ArrayType: access.ArrayTypes[expression.Column], Value: value}
					key := fmt.Sprintf("%s\x00%s\x00%s\x00%t\x00%s\x00%T\x00%v", check.TypeName, check.ArrayType, expression.Operator, expression.Negate, expression.Value, value, value)
					id, seen := checkIndex[key]
					if !seen {
						id = len(checks)
						checkIndex[key] = id
						checks = append(checks, check)
					}
					ids = append(ids, id)
				}
				if !possible {
					matched[ref] = false
					continue
				}
				refs = append(refs, ref)
				refChecks = append(refChecks, ids)
			}
		}
	}
	var results []bool
	if len(checks) > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		var err error
		results, err = s.tenantDB.MatchFilters(ctx, plans[0].member.c.tenant, checks)
		cancel()
		if err != nil {
			slog.Warn("postgres change filter failed", "tenant", tenantID, "checks", len(checks), "error", err)
			return nil, fmt.Errorf("match postgres change filter: %w", err)
		}
	}
	for k, ref := range refs {
		ok := true
		for _, id := range refChecks[k] {
			if !results[id] {
				ok = false
				break
			}
		}
		matched[ref] = ok
	}
	return matched, nil
}
