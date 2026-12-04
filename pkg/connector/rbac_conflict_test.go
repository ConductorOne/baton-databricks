package connector

// Harness note: the rule-set write path goes through UpdateRuleSets (a PUT on
// /access-control/rule-sets) and these tests need per-request scripted 409 responses plus a
// scripted rule-sets read-back, so they wrap the existing group-side client wiring from
// newGroupBuilderWithHandler (groups_test.go) with a small scripted handler; fakeSCIMGroup is
// not used. The read-back scripted here mirrors the production closures in groups.go, which
// re-ListRuleSets and check principal membership after exhausted retries.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/conductorone/baton-databricks/pkg/databricks"
	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	ent "github.com/conductorone/baton-sdk/pkg/types/entitlement"
)

const (
	rbacConflictTestDetail    = "Internal RBAC store resource conflict. Consistency Token: 42"
	rbacConflictTestPrincipal = "users/alice@example.com"
)

// rbacConflictBuilder drives the scripted rule-set server. putResponses is the queue of
// (status, body) answers for successive rule-set PUTs ("" = success); readBackRules is the
// queue of grant_rules JSON arrays served to successive rule-set GETs (the last entry
// repeats; nil serves an empty rule-set list); groupRoles is the read-back group state served
// to the (retained) group-roles GET. Counters expose which endpoints were hit so tests can
// pin the read-back dimension. extra, when set, fully handles a request it returns true for.
type rbacConflictBuilder struct {
	g              *groupBuilder
	writes         int
	ruleSetGets    int
	groupRolesGets int
}

func newRBACConflictBuilder(t *testing.T, putResponses []string, readBackRules []string, groupRoles string, extra func(w http.ResponseWriter, req *http.Request) bool) *rbacConflictBuilder {
	t.Helper()

	b := &rbacConflictBuilder{}
	putQueue := append([]string(nil), putResponses...)
	getQueue := append([]string(nil), readBackRules...)
	b.g = newGroupBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		if extra != nil && extra(w, req) {
			return
		}
		switch {
		case req.Method == http.MethodPut && req.URL.Path == "/api/2.0/preview/accounts/acc-1/access-control/rule-sets":
			b.writes++
			if len(putQueue) == 0 {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"detail":"no scripted response"}`))
				return
			}
			resp := putQueue[0]
			putQueue = putQueue[1:]
			if resp == "" {
				// an empty entry scripts a successful write
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{}`))
				return
			}
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(resp))
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/preview/accounts/acc-1/access-control/rule-sets":
			b.ruleSetGets++
			w.Header().Set("Content-Type", "application/json")
			rules := "[]"
			switch {
			case len(getQueue) > 1:
				rules = getQueue[0]
				getQueue = getQueue[1:]
			case len(getQueue) == 1:
				rules = getQueue[0]
			}
			_, _ = w.Write([]byte(`{"grant_rules":` + rules + `,"etag":"etag-1"}`))
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Groups/g-target":
			b.groupRolesGets++
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"g-target","displayName":"Target Group","roles":` + groupRoles + `}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})
	return b
}

func conflictBody(detail string) string {
	return `{"detail":"` + detail + `"}`
}

func fourConflicts() []string {
	c := conflictBody(rbacConflictTestDetail)
	return []string{c, c, c, c}
}

// runRuleSetGrant drives the grant rule-set write the way the production groups.go Grant
// closure does: the read-back re-ListRuleSets and checks principal membership.
func runRuleSetGrant(g *groupBuilder, ruleSets []databricks.RuleSet) error {
	rebase := func(fresh []databricks.RuleSet) []databricks.RuleSet {
		for i, ruleSet := range fresh {
			if ruleSet.Role != groupManagerEntitlement {
				continue
			}
			if slices.Contains(ruleSet.Principals, rbacConflictTestPrincipal) {
				return fresh
			}
			fresh[i].Principals = append(fresh[i].Principals, rbacConflictTestPrincipal)
			return fresh
		}
		return append(fresh, databricks.RuleSet{Role: groupManagerEntitlement, Principals: []string{rbacConflictTestPrincipal}})
	}
	return g.updateRuleSetsResolvingConflict(context.Background(), "", "g-target", ruleSets, rebase, func() (bool, error) {
		fresh, _, err := g.client.ListRuleSetsNoCache(context.Background(), "", GroupsType, "g-target")
		if err != nil {
			return false, err
		}
		for _, ruleSet := range fresh {
			if ruleSet.Role == groupManagerEntitlement {
				return slices.Contains(ruleSet.Principals, rbacConflictTestPrincipal), nil
			}
		}
		return false, nil
	})
}

// runRuleSetRevoke drives the revoke-shaped predicate the way the production groups.go Revoke
// closure does: already revoked when the principal is no longer in the role's rule set (a
// rule set that is gone entirely is also already revoked).
func runRuleSetRevoke(g *groupBuilder, ruleSets []databricks.RuleSet) error {
	rebase := func(fresh []databricks.RuleSet) []databricks.RuleSet {
		for i, ruleSet := range fresh {
			if ruleSet.Role != groupManagerEntitlement {
				continue
			}
			if !slices.Contains(ruleSet.Principals, rbacConflictTestPrincipal) {
				return fresh
			}
			if len(ruleSet.Principals) == 1 {
				return slices.Delete(fresh, i, i+1)
			}
			pI := slices.Index(ruleSet.Principals, rbacConflictTestPrincipal)
			fresh[i].Principals = slices.Delete(ruleSet.Principals, pI, pI+1)
			return fresh
		}
		return fresh
	}
	return g.updateRuleSetsResolvingConflict(context.Background(), "", "g-target", ruleSets, rebase, func() (bool, error) {
		fresh, _, err := g.client.ListRuleSetsNoCache(context.Background(), "", GroupsType, "g-target")
		if err != nil {
			return false, err
		}
		for _, ruleSet := range fresh {
			if ruleSet.Role == groupManagerEntitlement {
				return !slices.Contains(ruleSet.Principals, rbacConflictTestPrincipal), nil
			}
		}
		return true, nil
	})
}

func testRuleSets() []databricks.RuleSet {
	return []databricks.RuleSet{{Role: groupManagerEntitlement, Principals: []string{rbacConflictTestPrincipal}}}
}

// TestRuleSetGrantRetriesRBACConflict: the first write conflicts with the RBAC-store marker,
// the retry succeeds — exactly 2 write calls, no error.
func TestRuleSetGrantRetriesRBACConflict(t *testing.T) {
	b := newRBACConflictBuilder(t, []string{conflictBody(rbacConflictTestDetail), ""}, []string{"[]"}, `[{"value":"account_admin"}]`, nil)

	if err := runRuleSetGrant(b.g, testRuleSets()); err != nil {
		t.Fatalf("Grant with a transient RBAC conflict returned error: %v", err)
	}
	if b.writes != 2 {
		t.Errorf("rule-set write calls = %d, want 2 (conflict + successful retry)", b.writes)
	}
}

// TestRuleSetGrantRBACConflictStateAlreadyApplied: every retry conflicts (4 write calls), but
// the read-back shows the principal already in the role's rule set, so the outcome is success.
func TestRuleSetGrantRBACConflictStateAlreadyApplied(t *testing.T) {
	b := newRBACConflictBuilder(t, fourConflicts(), []string{`[{"role":"` + groupManagerEntitlement + `","principals":["` + rbacConflictTestPrincipal + `"]}]`}, `[{"value":"account_admin"}]`, nil)

	if err := runRuleSetGrant(b.g, testRuleSets()); err != nil {
		t.Fatalf("Grant whose desired state is already applied returned error: %v", err)
	}
	if b.writes != 4 {
		t.Errorf("rule-set write calls = %d, want 4 (initial + 3 retries)", b.writes)
	}
}

// TestRuleSetGrantRBACConflictStateNotAchievedFailsClosed: every retry conflicts and the
// read-back shows the principal NOT in the rule set — the last conflict is surfaced, never
// masked.
func TestRuleSetGrantRBACConflictStateNotAchievedFailsClosed(t *testing.T) {
	b := newRBACConflictBuilder(t, fourConflicts(), []string{`[{"role":"` + groupManagerEntitlement + `","principals":["users/other"]}]`}, `[{"value":"account_admin"}]`, nil)

	err := runRuleSetGrant(b.g, testRuleSets())
	if err == nil {
		t.Fatal("Grant with an unresolved RBAC conflict succeeded, want error")
	}
	if b.writes != 4 {
		t.Errorf("rule-set write calls = %d, want 4 (initial + 3 retries)", b.writes)
	}
	if !strings.HasPrefix(err.Error(), "databricks-connector: failed to update rule sets for group g-target: ") {
		t.Errorf("error %q lost the databricks-connector: prefix and group context", err)
	}
	var apiErr *databricks.APIError
	if !errors.As(err, &apiErr) {
		t.Errorf("error %v does not wrap the APIError", err)
	}
}

// TestRuleSetGrantAlreadyExistsDetailInstantSuccess: a 409 whose Detail is AlreadyExists is
// success with zero retries — a single write call.
func TestRuleSetGrantAlreadyExistsDetailInstantSuccess(t *testing.T) {
	b := newRBACConflictBuilder(t, []string{conflictBody(databricks.AlreadyExists)}, []string{"[]"}, `[{"value":"account_admin"}]`, nil)

	if err := runRuleSetGrant(b.g, testRuleSets()); err != nil {
		t.Fatalf("Grant on an AlreadyExists 409 returned error: %v", err)
	}
	if b.writes != 1 {
		t.Errorf("rule-set write calls = %d, want 1 (no retries)", b.writes)
	}
}

// TestRuleSetNonRBACConflict409NoRetry: a 409 that is neither AlreadyExists nor the RBAC
// marker is a hard error with exactly one write call — never retried.
func TestRuleSetNonRBACConflict409NoRetry(t *testing.T) {
	b := newRBACConflictBuilder(t, []string{conflictBody("some other conflict")}, []string{"[]"}, `[{"value":"account_admin"}]`, nil)

	err := runRuleSetGrant(b.g, testRuleSets())
	if err == nil {
		t.Fatal("Grant on an unrelated 409 succeeded, want error")
	}
	if b.writes != 1 {
		t.Errorf("rule-set write calls = %d, want 1 (no retries)", b.writes)
	}
	if !strings.HasPrefix(err.Error(), "databricks-connector: failed to update rule sets for group g-target: ") {
		t.Errorf("error %q lost the databricks-connector: prefix and group context", err)
	}
	var apiErr *databricks.APIError
	if !errors.As(err, &apiErr) {
		t.Errorf("error %v does not wrap the APIError", err)
	}
}

// TestRuleSetGrantReadBackErrorFailsClosed: when the read-back itself errors after every
// retry conflicted, the error is surfaced (fail closed) instead of masking the conflict.
func TestRuleSetGrantReadBackErrorFailsClosed(t *testing.T) {
	b := newRBACConflictBuilder(t, fourConflicts(), []string{`[{"role":"` + groupManagerEntitlement + `","principals":["` + rbacConflictTestPrincipal + `"]}]`}, `[{"value":"account_admin"}]`, nil)

	err := b.g.updateRuleSetsResolvingConflict(context.Background(), "", "g-target", testRuleSets(), func(fresh []databricks.RuleSet) []databricks.RuleSet { return fresh }, func() (bool, error) {
		return false, errors.New("read-back exploded")
	})
	if err == nil {
		t.Fatal("Grant with a failing read-back succeeded, want error")
	}
	if !strings.HasPrefix(err.Error(), "databricks-connector: failed to read back rule sets for group g-target: ") {
		t.Errorf("error %q does not name the failed read-back", err)
	}
	if b.writes != 4 {
		t.Errorf("rule-set write calls = %d, want 4 (initial + 3 retries)", b.writes)
	}
}

// TestRuleSetGrantConflictPrincipalMissingWhileRoleExistsFailsClosed pins the read-back
// DIMENSION: the group itself still holds the role (the fixture the retired groupHasPermission
// predicate would have read as "already applied"), yet the read-back never consults it —
// zero group-roles GETs — and the principal-missing rule set fails the grant closed.
func TestRuleSetGrantConflictPrincipalMissingWhileRoleExistsFailsClosed(t *testing.T) {
	groupRoles := `[{"value":"` + groupManagerEntitlement + `"}]`
	b := newRBACConflictBuilder(t, fourConflicts(), []string{`[{"role":"` + groupManagerEntitlement + `","principals":["users/other"]}]`}, groupRoles, nil)

	// the retired predicate really would have passed on this fixture — the masking it enabled
	// is what this test pins shut
	var group databricks.Group
	if err := json.Unmarshal([]byte(`{"id":"g-target","roles":`+groupRoles+`}`), &group); err != nil {
		t.Fatalf("unmarshal group fixture: %v", err)
	}
	if !groupHasPermission(&group, false, groupManagerEntitlement) {
		t.Fatal("fixture must satisfy the retired group-roles predicate for this pin to be meaningful")
	}

	err := runRuleSetGrant(b.g, testRuleSets())
	if err == nil {
		t.Fatal("Grant masked by the group-level role succeeded, want error")
	}
	if b.groupRolesGets != 0 {
		t.Errorf("group-roles GETs = %d, want 0 (read-back must use the rule-sets dimension)", b.groupRolesGets)
	}
	if b.writes != 4 {
		t.Errorf("rule-set write calls = %d, want 4 (initial + 3 retries)", b.writes)
	}
	var apiErr *databricks.APIError
	if !errors.As(err, &apiErr) {
		t.Errorf("error %v does not wrap the APIError", err)
	}
}

// TestRuleSetRevokeReadBackPrincipalAbsentSucceeds: every retry conflicts, but the read-back
// shows the role surviving with OTHER principals only — the revoke is already applied, so the
// outcome is success.
func TestRuleSetRevokeReadBackPrincipalAbsentSucceeds(t *testing.T) {
	b := newRBACConflictBuilder(t, fourConflicts(), []string{`[{"role":"` + groupManagerEntitlement + `","principals":["users/other"]}]`}, `[{"value":"account_admin"}]`, nil)

	if err := runRuleSetRevoke(b.g, testRuleSets()); err != nil {
		t.Fatalf("Revoke whose desired state is already applied returned error: %v", err)
	}
	if b.writes != 4 {
		t.Errorf("rule-set write calls = %d, want 4 (initial + 3 retries)", b.writes)
	}
}

// TestWorkspacePlaneRuleSetGrantRetriesConflict covers the workspace-plane URLs: both the
// write and the read-back use the workspace rule-sets endpoint, and a marker-scoped 409 is
// retried to success there too.
func TestWorkspacePlaneRuleSetGrantRetriesConflict(t *testing.T) {
	writes := 0
	putQueue := []string{conflictBody(rbacConflictTestDetail), ""}
	g := newGroupBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodPut && req.URL.Path == "/api/2.0/preview/accounts/access-control/rule-sets":
			writes++
			resp := putQueue[0]
			putQueue = putQueue[1:]
			if resp == "" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{}`))
				return
			}
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(resp))
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/preview/accounts/access-control/rule-sets":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"grant_rules":[],"etag":"etag-1"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	rebase := func(fresh []databricks.RuleSet) []databricks.RuleSet {
		for i, ruleSet := range fresh {
			if ruleSet.Role != groupManagerEntitlement {
				continue
			}
			if slices.Contains(ruleSet.Principals, rbacConflictTestPrincipal) {
				return fresh
			}
			fresh[i].Principals = append(fresh[i].Principals, rbacConflictTestPrincipal)
			return fresh
		}
		return append(fresh, databricks.RuleSet{Role: groupManagerEntitlement, Principals: []string{rbacConflictTestPrincipal}})
	}
	err := g.updateRuleSetsResolvingConflict(context.Background(), "ws1", "g-target", testRuleSets(), rebase, func() (bool, error) {
		fresh, _, err := g.client.ListRuleSetsNoCache(context.Background(), "ws1", GroupsType, "g-target")
		if err != nil {
			return false, err
		}
		for _, ruleSet := range fresh {
			if ruleSet.Role == groupManagerEntitlement {
				return slices.Contains(ruleSet.Principals, rbacConflictTestPrincipal), nil
			}
		}
		return false, nil
	})
	if err != nil {
		t.Fatalf("workspace-plane grant with a transient RBAC conflict returned error: %v", err)
	}
	if writes != 2 {
		t.Errorf("rule-set write calls = %d, want 2 (conflict + successful retry)", writes)
	}
}

// TestRuleSetGrantCancelledCtxAbortsBackoff: a cancelled context aborts the backoff wait —
// the error wraps context.Canceled and no further writes happen after the first conflict.
func TestRuleSetGrantCancelledCtxAbortsBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cancelled := false
	b := newRBACConflictBuilder(t, fourConflicts(), []string{"[]"}, `[]`, func(w http.ResponseWriter, req *http.Request) bool {
		if req.Method == http.MethodPut && !cancelled {
			cancelled = true
			cancel()
		}
		return false
	})

	err := b.g.updateRuleSetsResolvingConflict(ctx, "", "g-target", testRuleSets(), func(fresh []databricks.RuleSet) []databricks.RuleSet { return fresh }, func() (bool, error) {
		return false, nil
	})
	if err == nil {
		t.Fatal("cancelled Grant returned success, want error")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("error %v does not wrap context.Canceled", err)
	}
	if !strings.HasPrefix(err.Error(), "databricks-connector: ") {
		t.Errorf("error %q lost the databricks-connector: prefix", err)
	}
	if b.writes != 1 {
		t.Errorf("rule-set write calls = %d, want 1 (abort before any retry)", b.writes)
	}
}

// TestGroupGrantRBACConflictFailsClosedThroughBuilder drives the REAL groupBuilder.Grant
// through the exhausted-conflict path: pre-write list (principal absent) → principal prep →
// 4 conflicting writes → rule-sets read-back (principal still absent) → fail closed, with the
// group AND principal named in the surfaced error.
func TestGroupGrantRBACConflictFailsClosedThroughBuilder(t *testing.T) {
	writes := 0
	putQueue := fourConflicts()
	g := newGroupBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users":
			// principal prep (FindUsername → ListUsers with a filter)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"Resources":[{"id":"1001","userName":"alice@example.com"}],"totalResults":1}`))
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/preview/accounts/acc-1/access-control/rule-sets":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"grant_rules":[{"role":"` + groupManagerEntitlement + `","principals":["users/other"]}],"etag":"etag-1"}`))
		case req.Method == http.MethodPut && req.URL.Path == "/api/2.0/preview/accounts/acc-1/access-control/rule-sets":
			writes++
			resp := putQueue[0]
			putQueue = putQueue[1:]
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(resp))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	targetGroup := testTargetGroupResource(t, "g-target")
	entitlement := ent.NewAssignmentEntitlement(targetGroup, groupManagerEntitlement)

	_, err := g.Grant(context.Background(), testNumericUser(t), entitlement)
	if err == nil {
		t.Fatal("Grant with an unresolved RBAC conflict succeeded, want error")
	}
	if writes != 4 {
		t.Errorf("rule-set write calls = %d, want 4 (initial + 3 retries)", writes)
	}
	if !strings.Contains(err.Error(), "databricks-connector: failed to update rule sets for group g-target (principal 1001): ") {
		t.Errorf("error %q does not name the group and the principal through the production call-site wrap", err)
	}
	var apiErr *databricks.APIError
	if !errors.As(err, &apiErr) {
		t.Errorf("error %v does not wrap the APIError", err)
	}
}

// TestGroupRevokeRBACConflictReadBackAbsentSucceedsThroughBuilder drives the REAL
// groupBuilder.Revoke through the exhausted-conflict path: pre-write list (principal present)
// → principal prep → 4 conflicting writes → rule-sets read-back (principal absent) → the
// revoke already applied, success with no error.
func TestGroupRevokeRBACConflictReadBackAbsentSucceedsThroughBuilder(t *testing.T) {
	writes := 0
	putQueue := fourConflicts()
	ruleSetGets := 0
	getRules := []string{
		`[{"role":"` + groupManagerEntitlement + `","principals":["` + rbacConflictTestPrincipal + `"]}]`, // pre-write list
		`[{"role":"` + groupManagerEntitlement + `","principals":["users/other"]}]`,                       // read-back
	}
	g := newGroupBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"Resources":[{"id":"1001","userName":"alice@example.com"}],"totalResults":1}`))
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/preview/accounts/acc-1/access-control/rule-sets":
			rules := getRules[0]
			if ruleSetGets > 0 && len(getRules) > 1 {
				rules = getRules[1]
			}
			ruleSetGets++
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"grant_rules":` + rules + `,"etag":"etag-1"}`))
		case req.Method == http.MethodPut && req.URL.Path == "/api/2.0/preview/accounts/acc-1/access-control/rule-sets":
			writes++
			resp := putQueue[0]
			putQueue = putQueue[1:]
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(resp))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	targetGroup := testTargetGroupResource(t, "g-target")
	entitlement := ent.NewAssignmentEntitlement(targetGroup, groupManagerEntitlement)

	// Simulate the production steady state: the client already holds an etag from prior
	// reads, so the pre-write list GET and the read-back GET share one uhttp cache key. The
	// read-back must still reach the wire (ListRuleSetsNoCache) — under a cache-eligible
	// read-back this test fails closed on the stale pre-write body.
	g.client.UpdateEtag("etag-1")

	_, err := g.Revoke(context.Background(), &v2.Grant{Principal: testNumericUser(t), Entitlement: entitlement})
	if err != nil {
		t.Fatalf("Revoke whose desired state is already applied returned error: %v", err)
	}
	if writes != 4 {
		t.Errorf("rule-set write calls = %d, want 4 (initial + 3 retries)", writes)
	}
}

// TestRuleSetGrantRBACConflictRebasesOnFreshList pins the stale-etag convergence: the
// RBAC store may have moved on between the caller's read and the conflict write, so on
// the first marker 409 the retry must carry the intended change re-applied to a freshly
// listed state (other principals preserved), not the stale pre-write body.
func TestRuleSetGrantRBACConflictRebasesOnFreshList(t *testing.T) {
	var putBodies []string
	ruleSetGets := 0
	putQueue := []string{conflictBody(rbacConflictTestDetail), ""}
	g := newGroupBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/preview/accounts/acc-1/access-control/rule-sets":
			ruleSetGets++
			// fresh state: the role exists with ANOTHER principal only
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"grant_rules":[{"role":"` + groupManagerEntitlement + `","principals":["users/other"]}],"etag":"etag-1"}`))
		case req.Method == http.MethodPut && req.URL.Path == "/api/2.0/preview/accounts/acc-1/access-control/rule-sets":
			body, err := io.ReadAll(req.Body)
			if err != nil {
				t.Errorf("read PUT body: %v", err)
			}
			putBodies = append(putBodies, string(body))
			resp := putQueue[0]
			putQueue = putQueue[1:]
			if resp == "" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{}`))
				return
			}
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(resp))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	if err := runRuleSetGrant(g, testRuleSets()); err != nil {
		t.Fatalf("grant with a stale-etag RBAC conflict returned error: %v", err)
	}
	if ruleSetGets != 1 {
		t.Errorf("rule-set GETs = %d, want 1 (the fresh re-list after the first conflict)", ruleSetGets)
	}
	if len(putBodies) != 2 {
		t.Fatalf("rule-set PUTs = %d, want 2 (conflict + successful retry)", len(putBodies))
	}
	if strings.Contains(putBodies[0], "users/other") {
		t.Errorf("first PUT body already carried the fresh-state principal: %s", putBodies[0])
	}
	if !strings.Contains(putBodies[1], "users/other") || !strings.Contains(putBodies[1], rbacConflictTestPrincipal) {
		t.Errorf("retry PUT body %s lost the fresh-state principal or the intended one", putBodies[1])
	}
}

// TestGroupGrantThenRevokeWithinCacheTTLRevokesForReal pins the cache-bypassed pre-write
// short-circuit reads on the group rule-set paths: a grant followed by a revoke inside the
// uhttp cache TTL must revoke for real. The revoke's short-circuit rule-sets GET serves the
// post-grant state; a cached read would return the pre-grant body (the role's rule set
// without this principal) and misreport success with no write while the granted access stays.
func TestGroupGrantThenRevokeWithinCacheTTLRevokesForReal(t *testing.T) {
	ruleSetGets := 0
	writes := 0

	g := newGroupBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users":
			// principal prep (FindUsername → ListUsers with a filter)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"Resources":[{"id":"1001","userName":"alice@example.com"}],"totalResults":1}`))
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/preview/accounts/acc-1/access-control/rule-sets":
			ruleSetGets++
			rules := "[]" // pre-grant: no rule set for the role
			if ruleSetGets > 1 {
				rules = `[{"role":"` + groupManagerEntitlement + `","principals":["` + rbacConflictTestPrincipal + `"]}]`
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"grant_rules":` + rules + `,"etag":"etag-1"}`))
		case req.Method == http.MethodPut && req.URL.Path == "/api/2.0/preview/accounts/acc-1/access-control/rule-sets":
			writes++
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	targetGroup := testTargetGroupResource(t, "g-target")
	entitlement := ent.NewAssignmentEntitlement(targetGroup, groupManagerEntitlement)

	if _, err := g.Grant(context.Background(), testNumericUser(t), entitlement); err != nil {
		t.Fatalf("Grant failed: %v", err)
	}

	annos, err := g.Revoke(context.Background(), &v2.Grant{Principal: testNumericUser(t), Entitlement: entitlement})
	if err != nil {
		t.Fatalf("Revoke failed: %v", err)
	}
	if annos.Contains(&v2.GrantAlreadyRevoked{}) {
		t.Error("Revoke misreported GrantAlreadyRevoked off a stale cached rule-sets read")
	}
	if ruleSetGets != 2 {
		t.Errorf("rule-set GETs = %d, want 2 (the revoke's short-circuit read must bypass the cache and reach the wire)", ruleSetGets)
	}
	if writes != 2 {
		t.Errorf("rule-set write calls = %d, want 2 (grant add + revoke remove)", writes)
	}
}

// TestRuleSetGrantAlreadyExistsOnRetryInstantSuccess pins the retry-loop AlreadyExists
// resolution: a 409 Detail == AlreadyExists on a RETRY write (a concurrent actor created the
// role's rule set between the re-list and the retry) is success, exactly like the first
// write — not a hard error.
func TestRuleSetGrantAlreadyExistsOnRetryInstantSuccess(t *testing.T) {
	b := newRBACConflictBuilder(t, []string{conflictBody(rbacConflictTestDetail), conflictBody(databricks.AlreadyExists)}, []string{"[]"}, `[{"value":"account_admin"}]`, nil)

	if err := runRuleSetGrant(b.g, testRuleSets()); err != nil {
		t.Fatalf("Grant with an AlreadyExists 409 on the first retry returned error: %v", err)
	}
	if b.writes != 2 {
		t.Errorf("rule-set write calls = %d, want 2 (initial + one retry, resolved as success)", b.writes)
	}
}
