package tenantdb

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/supabase-community/go-realtime/internal/auth"
	filterexpr "github.com/supabase-community/go-realtime/internal/filter"
	"github.com/supabase-community/go-realtime/internal/tenant"
)

// ChangeIdentity is the database identity one subscriber's RLS checks run as:
// the role and JWT claims policies see, plus the request headers native exposes
// to them.
type ChangeIdentity struct {
	Claims  auth.Claims
	Headers map[string]string
}

// AuthorizeChangesBatch applies current catalog privileges and RLS for several
// subscriber identities in one transaction. wanted[i] lists indexes into
// changes for identity i, and the result has the same shape: result[i][k] is
// the access of identity i to changes[wanted[i][k]].
//
// Identities with the same role, claims and headers are evaluated once,
// catalog metadata is loaded once per role and relation, and every identity's
// set-wise visibility query travels in one pipelined round trip. A hidden row
// is rechecked only while the transaction that wrote it is not yet visible to
// the checking snapshot; a row hidden under a snapshot that already includes
// its transaction is a policy denial (or the row is gone) and is final. If a
// transaction still is not visible when the rechecks run out, the batch fails
// with ErrChangeNotYetVisible rather than treating its rows as denied.
func (m *Manager) AuthorizeChangesBatch(ctx context.Context, t tenant.Tenant, changes []ChangeAuthorization, identities []ChangeIdentity, wanted [][]int) ([][]ChangeAccess, error) {
	if len(wanted) != len(identities) {
		return nil, fmt.Errorf("authorize changes: %d identities but %d wanted lists", len(identities), len(wanted))
	}
	result := make([][]ChangeAccess, len(identities))
	total := 0
	for i := range identities {
		result[i] = make([]ChangeAccess, len(wanted[i]))
		for _, index := range wanted[i] {
			if index < 0 || index >= len(changes) {
				return nil, fmt.Errorf("authorize changes: change index %d out of range", index)
			}
			if !safeIdent(changes[index].Schema) || !safeIdent(changes[index].Table) {
				return nil, fmt.Errorf("invalid relation name")
			}
		}
		total += len(wanted[i])
	}
	if total == 0 {
		return result, nil
	}
	p, err := m.Pool(ctx, t)
	if err != nil {
		return nil, err
	}
	// READ COMMITTED explicitly: rechecking a row whose commit was not yet
	// visible relies on every statement taking a fresh snapshot, whatever the
	// database's default_transaction_isolation is.
	tx, err := p.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	// Deduplicate identities and collect, per unique identity, the changes it
	// needs (each change once).
	type uniqueIdentity struct {
		role, sub, claims, headers string
		changes                    []int
		slot                       map[int]int // change index -> position in changes
	}
	var unique []*uniqueIdentity
	byKey := map[string]int{}
	owner := make([]int, len(identities))
	for i, identity := range identities {
		claimsJSON, _ := json.Marshal(identity.Claims)
		headersJSON, _ := json.Marshal(identity.Headers)
		role, _ := identity.Claims["role"].(string)
		sub, _ := identity.Claims["sub"].(string)
		key := role + "\x00" + string(claimsJSON) + "\x00" + string(headersJSON)
		u, ok := byKey[key]
		if !ok {
			u = len(unique)
			byKey[key] = u
			unique = append(unique, &uniqueIdentity{role: role, sub: sub, claims: string(claimsJSON), headers: string(headersJSON), slot: map[int]int{}})
		}
		owner[i] = u
		for _, index := range wanted[i] {
			if _, seen := unique[u].slot[index]; !seen {
				unique[u].slot[index] = len(unique[u].changes)
				unique[u].changes = append(unique[u].changes, index)
			}
		}
	}

	// Catalog facts, once per role and relation.
	metas, err := loadRelationMetas(ctx, tx, func(yield func(role, schema, table string)) {
		for _, u := range unique {
			for _, index := range u.changes {
				yield(u.role, changes[index].Schema, changes[index].Table)
			}
		}
	})
	if err != nil {
		return nil, err
	}

	// Decide every (identity, change) that catalog rules settle, and collect
	// the ones that need a row-level check.
	flat := make([][]ChangeAccess, len(unique))
	var checks []rlsCheck
	var states []ChangeAccess
	for u, identity := range unique {
		flat[u] = make([]ChangeAccess, len(identity.changes))
		for position, index := range identity.changes {
			change := changes[index]
			meta := metas[relationKey{identity.role, change.Schema, change.Table}]
			if meta == nil || !meta.exists {
				// The relation was dropped or renamed after the change was
				// decoded: its policies can no longer be evaluated, so deny.
				flat[u][position] = ChangeAccess{Selectable: map[string]bool{}, PrimaryKey: map[string]bool{}, ColumnTypes: map[string]string{}, ArrayTypes: map[string]string{}}
				continue
			}
			access := meta.access
			if change.Event != "DELETE" {
				if len(access.PrimaryKey) == 0 {
					access.Visible = true
					access.Errors = []string{"Error 400: Bad Request, no primary key"}
					flat[u][position] = access
					continue
				}
				unauthorized := false
				for key := range access.PrimaryKey {
					if !access.Selectable[key] {
						unauthorized = true
						break
					}
				}
				if unauthorized {
					access.Visible = true
					access.Errors = []string{"Error 401: Unauthorized"}
					flat[u][position] = access
					continue
				}
			}
			if !access.RLSEnabled || change.Event == "DELETE" {
				access.Visible = true
				flat[u][position] = access
				continue
			}
			record := make(map[string]any, len(meta.primaryKeys))
			missing := false
			for _, key := range meta.primaryKeys {
				value, ok := change.Record[key]
				if !ok {
					value, ok = change.OldRecord[key]
				}
				if !ok {
					missing = true
					break
				}
				record[key] = value
			}
			if missing {
				access.Visible = true
				access.Errors = []string{"Error 400: Bad Request, missing primary key"}
				flat[u][position] = access
				continue
			}
			flat[u][position] = access
			checks = append(checks, rlsCheck{identity: u, position: position, meta: meta, record: record, xid: change.Xid})
			states = append(states, access)
		}
	}

	if len(checks) > 0 {
		evaluate := func(indexes []int) ([]rlsVisibility, error) {
			return evaluateRLSBatch(ctx, tx, checks, indexes, func(u int) []any {
				identity := unique[u]
				return []any{identity.role, identity.claims, identity.sub, identity.headers}
			})
		}
		all := make([]int, len(checks))
		for i := range all {
			all[i] = i
		}
		if err = evaluateRLSVisibilityWithRetry(ctx, all, states, evaluate); err != nil {
			return nil, err
		}
		for i, check := range checks {
			flat[check.identity][check.position] = states[i]
		}
	}

	for i := range identities {
		u := unique[owner[i]]
		for k, index := range wanted[i] {
			result[i][k] = flat[owner[i]][u.slot[index]]
		}
	}
	return result, nil
}

type relationKey struct{ role, schema, table string }

type relationMeta struct {
	schema, table string
	exists        bool
	access        ChangeAccess // RLSEnabled, Selectable, PrimaryKey, ColumnTypes, ArrayTypes; shared, never mutated
	primaryKeys   []string     // sorted
	query         string       // set-wise visibility query
}

// loadRelationMetas reads relrowsecurity and column privileges, primary key
// membership and types for each distinct (role, schema, table) in one
// pipelined round trip.
func loadRelationMetas(ctx context.Context, tx pgx.Tx, each func(yield func(role, schema, table string))) (map[relationKey]*relationMeta, error) {
	metas := map[relationKey]*relationMeta{}
	var order []relationKey
	each(func(role, schema, table string) {
		key := relationKey{role, schema, table}
		if _, ok := metas[key]; !ok {
			metas[key] = &relationMeta{schema: schema, table: table}
			order = append(order, key)
		}
	})
	batch := &pgx.Batch{}
	for _, key := range order {
		batch.Queue(`SELECT c.relrowsecurity, a.attname,
		has_column_privilege($1, c.oid, a.attnum, 'SELECT'),
		COALESCE(i.indisprimary AND a.attnum = ANY(i.indkey), false),
		format_type(a.atttypid,a.atttypmod), format_type(t.typarray,NULL)
	FROM pg_class c
	JOIN pg_namespace n ON n.oid=c.relnamespace
	JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
	JOIN pg_type t ON t.oid=a.atttypid
	LEFT JOIN pg_index i ON i.indrelid=c.oid AND i.indisprimary
	WHERE n.nspname=$2 AND c.relname=$3 ORDER BY a.attnum`, key.role, key.schema, key.table)
	}
	results := tx.SendBatch(ctx, batch)
	defer results.Close()
	for _, key := range order {
		meta := metas[key]
		meta.access = ChangeAccess{Selectable: map[string]bool{}, PrimaryKey: map[string]bool{}, ColumnTypes: map[string]string{}, ArrayTypes: map[string]string{}}
		rows, err := results.Query()
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var rls, selectable, primary bool
			var name, typeName string
			var arrayType *string
			if err = rows.Scan(&rls, &name, &selectable, &primary, &typeName, &arrayType); err != nil {
				rows.Close()
				return nil, err
			}
			meta.exists = true
			meta.access.RLSEnabled = rls
			meta.access.Selectable[name] = selectable
			meta.access.ColumnTypes[name] = typeName
			if arrayType != nil {
				meta.access.ArrayTypes[name] = *arrayType
			}
			if primary {
				meta.access.PrimaryKey[name] = true
				meta.primaryKeys = append(meta.primaryKeys, name)
			}
		}
		rows.Close()
		if err = rows.Err(); err != nil {
			return nil, err
		}
		sort.Strings(meta.primaryKeys)
		meta.query = visibilityQuery(meta.schema, meta.table, meta.primaryKeys)
	}
	return metas, results.Close()
}

// visibilityQuery checks, under the current role and claims, whether each
// input primary key still names a row the policies let the role select, and
// whether the input's transaction is visible to the same statement snapshot.
//
// The keys are first extracted into plain typed columns and each row is looked
// up through a LATERAL ... LIMIT 1 probe on `target.pk = input.k`. Under RLS a
// key computed from a record or JSON expression cannot be pushed below the
// policy's security barrier, and a correlated EXISTS lets the planner pick a
// hashed subplan; both turn every check into a sequential scan of the table
// that evaluates the policy on every row (milliseconds per check on a table of
// a few thousand rows). The probe is a primary-key index lookup instead.
// Primary keys are NOT NULL, so `=` matches exactly the rows IS NOT DISTINCT
// FROM did.
func visibilityQuery(schema, table string, primaryKeys []string) string {
	relation := pgx.Identifier{schema, table}.Sanitize()
	keys := make([]string, 0, len(primaryKeys))
	conditions := make([]string, 0, len(primaryKeys))
	for index, key := range primaryKeys {
		column := pgx.Identifier{key}.Sanitize()
		alias := pgx.Identifier{fmt.Sprintf("k%d", index)}.Sanitize()
		keys = append(keys, fmt.Sprintf("populated.%s AS %s", column, alias))
		conditions = append(conditions, fmt.Sprintf("target.%s = input.%s", column, alias))
	}
	if len(conditions) == 0 {
		keys = append(keys, `NULL AS "k0"`)
		conditions = append(conditions, "false")
	}
	return fmt.Sprintf(`WITH snap AS MATERIALIZED (SELECT pg_current_snapshot() AS current),
	input AS MATERIALIZED (
		SELECT item.ordinality, %s, ($2::text[])[item.ordinality]::xid8 AS xid
		FROM jsonb_array_elements($1::jsonb) WITH ORDINALITY AS item(value,ordinality)
		CROSS JOIN LATERAL jsonb_populate_record(NULL::%s,item.value) AS populated
	) SELECT input.ordinality::int, hit.found IS NOT NULL, pg_visible_in_snapshot(input.xid, snap.current)
	FROM input CROSS JOIN snap
	LEFT JOIN LATERAL (SELECT true AS found FROM %s AS target WHERE %s LIMIT 1) AS hit ON true
	ORDER BY input.ordinality`, strings.Join(keys, ", "), relation, relation, strings.Join(conditions, " AND "))
}

type rlsCheck struct {
	identity int // unique identity
	position int
	meta     *relationMeta
	record   map[string]any
	xid      uint64
}

// rlsVisibility is one row-level check result. committed reports whether the
// change's transaction was visible to the checking snapshot: nil when the
// transaction id is unknown.
type rlsVisibility struct {
	visible   bool
	committed *bool
}

const setRLSIdentity = `SELECT set_config('role',$1,true),set_config('request.jwt.claims',$2,true),set_config('request.jwt.claim.sub',$3,true),set_config('request.jwt.claim.role',$1,true),set_config('request.headers',$4,true)`

// evaluateRLSBatch runs the checks at indexes: per identity it switches the
// transaction-local role and claims, then evaluates each relation's rows
// set-wise, all in one pipelined round trip.
func evaluateRLSBatch(ctx context.Context, tx pgx.Tx, checks []rlsCheck, indexes []int, identityArgs func(int) []any) ([]rlsVisibility, error) {
	type relationGroup struct {
		meta    *relationMeta
		members []int // positions in indexes
	}
	type identityGroup struct {
		identity  int
		relations []*relationGroup
		byQuery   map[*relationMeta]*relationGroup
	}
	var groups []*identityGroup
	byIdentity := map[int]*identityGroup{}
	for position, index := range indexes {
		check := checks[index]
		group := byIdentity[check.identity]
		if group == nil {
			group = &identityGroup{identity: check.identity, byQuery: map[*relationMeta]*relationGroup{}}
			byIdentity[check.identity] = group
			groups = append(groups, group)
		}
		relation := group.byQuery[check.meta]
		if relation == nil {
			relation = &relationGroup{meta: check.meta}
			group.byQuery[check.meta] = relation
			group.relations = append(group.relations, relation)
		}
		relation.members = append(relation.members, position)
	}
	batch := &pgx.Batch{}
	for _, group := range groups {
		batch.Queue(setRLSIdentity, identityArgs(group.identity)...)
		for _, relation := range group.relations {
			records := make([]map[string]any, 0, len(relation.members))
			xids := make([]*string, 0, len(relation.members))
			for _, position := range relation.members {
				check := checks[indexes[position]]
				records = append(records, check.record)
				if check.xid == 0 {
					xids = append(xids, nil)
				} else {
					value := strconv.FormatUint(check.xid, 10)
					xids = append(xids, &value)
				}
			}
			recordsJSON, err := json.Marshal(records)
			if err != nil {
				return nil, err
			}
			batch.Queue(relation.meta.query, recordsJSON, xids)
		}
	}
	out := make([]rlsVisibility, len(indexes))
	results := tx.SendBatch(ctx, batch)
	defer results.Close()
	for _, group := range groups {
		if _, err := results.Exec(); err != nil {
			return nil, err
		}
		for _, relation := range group.relations {
			rows, err := results.Query()
			if err != nil {
				return nil, fmt.Errorf("evaluate batched RLS for %s.%s: %w", relation.meta.schema, relation.meta.table, err)
			}
			seen := 0
			for rows.Next() {
				var ordinal int
				var visible bool
				var committed *bool
				if err = rows.Scan(&ordinal, &visible, &committed); err != nil {
					rows.Close()
					return nil, err
				}
				if ordinal < 1 || ordinal > len(relation.members) {
					rows.Close()
					return nil, fmt.Errorf("invalid batched RLS ordinal %d", ordinal)
				}
				out[relation.members[ordinal-1]] = rlsVisibility{visible: visible, committed: committed}
				seen++
			}
			rows.Close()
			if err = rows.Err(); err != nil {
				return nil, err
			}
			if seen != len(relation.members) {
				return nil, fmt.Errorf("batched RLS returned %d of %d rows", seen, len(relation.members))
			}
		}
	}
	return out, results.Close()
}

// rlsVisibilityRetryDelays space the rechecks of a row that was hidden while
// its transaction was not yet visible to the checking snapshot. Logical
// decoding can deliver a commit before the committing backend has left the
// proc array (with synchronous replication, before the standby has confirmed
// it), so an immediate lookup can miss a row new snapshots will see. The
// transaction is known to be committed, so waiting for it is the earliest the
// change could be delivered anyway; the delays add up to well under the
// caller's timeout. Rows whose transaction id is unknown (changes relayed by
// an older node) get the first legacyRLSRetries rechecks and then count as
// denied, as before transaction ids were carried.
var rlsVisibilityRetryDelays = []time.Duration{2 * time.Millisecond, 8 * time.Millisecond, 40 * time.Millisecond, 200 * time.Millisecond, 500 * time.Millisecond, time.Second}

const legacyRLSRetries = 2

// evaluateRLSVisibilityWithRetry evaluates indexes into result and rechecks
// only rows that may still become visible: hidden while their transaction was
// not visible to the snapshot (or unknown). A row hidden under a snapshot that
// includes its transaction is a policy denial or a deleted row and is final,
// so ordinary RLS filtering costs one query rather than three plus sleeps. It
// returns ErrChangeNotYetVisible if a known transaction never became visible:
// the caller must not deliver the batch as if those rows were denied.
func evaluateRLSVisibilityWithRetry(ctx context.Context, indexes []int, result []ChangeAccess, evaluate func([]int) ([]rlsVisibility, error)) error {
	outcome, err := evaluate(indexes)
	if err != nil {
		return err
	}
	var pending []int
	for k, index := range indexes {
		result[index].Visible = outcome[k].visible
		if !outcome[k].visible && (outcome[k].committed == nil || !*outcome[k].committed) {
			pending = append(pending, index)
		}
	}
	for attempt, delay := range rlsVisibilityRetryDelays {
		if len(pending) == 0 {
			return nil
		}
		for _, index := range pending {
			result[index].RLSRetried = true
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		outcome, err = evaluate(pending)
		if err != nil {
			return err
		}
		next := pending[:0:0]
		for k, index := range pending {
			switch {
			case outcome[k].visible:
				result[index].Visible = true
				result[index].RLSRecovered = true
			case outcome[k].committed == nil:
				if attempt+1 < legacyRLSRetries {
					next = append(next, index)
				}
			case !*outcome[k].committed:
				next = append(next, index)
			}
		}
		pending = next
	}
	if len(pending) > 0 {
		return fmt.Errorf("%w: %d row checks after %d rechecks", ErrChangeNotYetVisible, len(pending), len(rlsVisibilityRetryDelays))
	}
	return nil
}

// FilterCheck is one typed comparison of a change column against a
// postgres_changes filter expression.
type FilterCheck struct {
	Expression filterexpr.Expression
	TypeName   string
	ArrayType  string
	Value      any // the change's column value
}

// MatchFilters evaluates filter comparisons with PostgreSQL's own type
// semantics, the same casts MatchFilter uses, in one pipelined round trip:
// comparisons that share a type and operator run as one set-wise statement.
func (m *Manager) MatchFilters(ctx context.Context, t tenant.Tenant, checks []FilterCheck) ([]bool, error) {
	out := make([]bool, len(checks))
	if len(checks) == 0 {
		return out, nil
	}
	type group struct {
		query   string
		members []int
		actual  []*string
		values  []*string
	}
	var groups []*group
	byQuery := map[string]*group{}
	for index, check := range checks {
		query, value, err := filterQuery(check.Expression, check.TypeName, check.ArrayType)
		if err != nil {
			return nil, err
		}
		g := byQuery[query]
		if g == nil {
			g = &group{query: query}
			byQuery[query] = g
			groups = append(groups, g)
		}
		g.members = append(g.members, index)
		g.actual = append(g.actual, textValue(postgresText(check.Value)))
		g.values = append(g.values, value)
	}
	p, err := m.Pool(ctx, t)
	if err != nil {
		return nil, err
	}
	batch := &pgx.Batch{}
	for _, g := range groups {
		batch.Queue(g.query, g.actual, g.values)
	}
	results := p.SendBatch(ctx, batch)
	defer results.Close()
	for _, g := range groups {
		rows, err := results.Query()
		if err != nil {
			return nil, err
		}
		seen := 0
		for rows.Next() {
			var ordinal int
			var matched bool
			if err = rows.Scan(&ordinal, &matched); err != nil {
				rows.Close()
				return nil, err
			}
			if ordinal < 1 || ordinal > len(g.members) {
				rows.Close()
				return nil, fmt.Errorf("invalid filter ordinal %d", ordinal)
			}
			out[g.members[ordinal-1]] = matched
			seen++
		}
		rows.Close()
		if err = rows.Err(); err != nil {
			return nil, err
		}
		if seen != len(g.members) {
			return nil, fmt.Errorf("filter batch returned %d of %d rows", seen, len(g.members))
		}
	}
	return out, results.Close()
}

// filterQuery returns the set-wise statement for one expression shape (its
// SQL depends only on type, operator and negation, so it is prepared once)
// and the filter operand for this expression.
func filterQuery(expression filterexpr.Expression, typeName, arrayType string) (string, *string, error) {
	condition, operand, err := filterCondition(expression, typeName, arrayType, "item.actual", "item.value")
	if err != nil {
		return "", nil, err
	}
	query := `SELECT item.ordinality::int, ` + condition + `
	FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS item(actual, value, ordinality)`
	return query, operand, nil
}

// filterCondition is the boolean SQL for one filter comparison, with the same
// casts and NULL handling as the single-expression matchTypedExpression.
func filterCondition(expression filterexpr.Expression, typeName, arrayType, actual, value string) (string, *string, error) {
	operand := expression.Value
	switch expression.Operator {
	case "is":
		keyword := strings.ToUpper(expression.Value)
		if keyword != "NULL" && keyword != "TRUE" && keyword != "FALSE" && keyword != "UNKNOWN" {
			return "", nil, fmt.Errorf("invalid value for is filter: %q", expression.Value)
		}
		operator := "IS"
		if expression.Negate {
			operator = "IS NOT"
		}
		return fmt.Sprintf(`(%s::text::%s %s %s)`, actual, typeName, operator, keyword), nil, nil
	case "isdistinct":
		operator := "IS DISTINCT FROM"
		if expression.Negate {
			operator = "IS NOT DISTINCT FROM"
		}
		return fmt.Sprintf(`(%s::text::%s %s %s::text::%s)`, actual, typeName, operator, value, typeName), &operand, nil
	case "in":
		operand = "{" + expression.Value + "}"
		condition := fmt.Sprintf(`COALESCE(%s::text::%s = ANY(%s::text::%s),false)`, actual, typeName, value, arrayType)
		if expression.Negate {
			condition = "(NOT " + condition + ")"
		}
		return condition, &operand, nil
	}
	operator, ok := map[string]string{"eq": "=", "neq": "!=", "lt": "<", "lte": "<=", "gt": ">", "gte": ">=", "like": "LIKE", "ilike": "ILIKE", "match": "~", "imatch": "~*"}[expression.Operator]
	if !ok {
		return "", nil, fmt.Errorf("unsupported filter operator %q", expression.Operator)
	}
	condition := fmt.Sprintf(`COALESCE(%s::text::%s %s %s::text::%s,false)`, actual, typeName, operator, value, typeName)
	if expression.Negate {
		condition = "(NOT " + condition + ")"
	}
	return condition, &operand, nil
}

func textValue(value any) *string {
	switch value := value.(type) {
	case nil:
		return nil
	case string:
		return &value
	default:
		text := fmt.Sprint(value)
		return &text
	}
}
