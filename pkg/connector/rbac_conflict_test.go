package connector

// Harness note: fakeSCIMGroup applies SCIM PATCHes to a group endpoint, but the rule-set
// write path goes through UpdateRuleSets (a PUT on /access-control/rule-sets) and the tests
// below need per-request scripted 409 responses, which fakeSCIMGroup does not model. So the
// tests wrap it with a small scripted handler (stated here per the TODO) and reuse the
// existing group-side client wiring via newGroupBuilderWithHandler.

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/conductorone/baton-databricks/pkg/databricks"
)

const rbacConflictTestDetail = "Internal RBAC store resource conflict. Consistency Token: 42"

// newRBACConflictBuilder returns a group builder on a scripted server. putResponses is the
// queue of (status, body) answers for successive rule-set PUTs; groupRoles is the read-back
// group state served to GetGroupNoCache.
func newRBACConflictBuilder(t *testing.T, putResponses []string, groupRoles string) (*groupBuilder, *int) {
	t.Helper()

	writes := 0
	r := newGroupBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodPut && req.URL.Path == "/api/2.0/preview/accounts/acc-1/access-control/rule-sets":
			writes++
			if len(putResponses) == 0 {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"detail":"no scripted response"}`))
				return
			}
			resp := putResponses[0]
			putResponses = putResponses[1:]
			if resp == "" {
				// an empty entry scripts a successful write
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{}`))
				return
			}
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(resp))
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Groups/g-target":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"g-target","displayName":"Target Group","roles":` + groupRoles + `}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})
	return r, &writes
}

func conflictBody(detail string) string {
	return `{"detail":"` + detail + `"}`
}

// runRuleSetGrant drives the grant rule-set write the way groups.go does, with the grant's
// alreadyApplied read-back (the group holds the role → already applied).
func runRuleSetGrant(g *groupBuilder, ruleSets []databricks.RuleSet) error {
	return g.updateRuleSetsResolvingConflict(context.Background(), "", "g-target", ruleSets, func() (bool, error) {
		fresh, _, err := g.client.GetGroupNoCache(context.Background(), "", "g-target", databricks.NewGroupRolesAttrVars())
		if err != nil {
			return false, err
		}
		return groupHasPermission(fresh, false, groupManagerEntitlement), nil
	})
}

func testRuleSets() []databricks.RuleSet {
	return []databricks.RuleSet{{Role: groupManagerEntitlement, Principals: []string{"users/u-new"}}}
}

// TestRuleSetGrantRetriesRBACConflict: the first write conflicts with the RBAC-store marker,
// the retry succeeds — exactly 2 write calls, no error.
func TestRuleSetGrantRetriesRBACConflict(t *testing.T) {
	g, writes := newRBACConflictBuilder(t, []string{conflictBody(rbacConflictTestDetail), ""}, `[{"value":"account_admin"}]`)

	if err := runRuleSetGrant(g, testRuleSets()); err != nil {
		t.Fatalf("Grant with a transient RBAC conflict returned error: %v", err)
	}
	if *writes != 2 {
		t.Errorf("rule-set write calls = %d, want 2 (conflict + successful retry)", *writes)
	}
}

// TestRuleSetGrantRBACConflictStateAlreadyApplied: every retry conflicts (4 write calls), but
// the read-back shows the group already holds the entitlement, so the outcome is success.
func TestRuleSetGrantRBACConflictStateAlreadyApplied(t *testing.T) {
	conflict := conflictBody(rbacConflictTestDetail)
	g, writes := newRBACConflictBuilder(t, []string{conflict, conflict, conflict, conflict}, `[{"value":"`+groupManagerEntitlement+`"}]`)

	if err := runRuleSetGrant(g, testRuleSets()); err != nil {
		t.Fatalf("Grant whose desired state is already applied returned error: %v", err)
	}
	if *writes != 4 {
		t.Errorf("rule-set write calls = %d, want 4 (initial + 3 retries)", *writes)
	}
}

// TestRuleSetGrantRBACConflictStateNotAchievedFailsClosed: every retry conflicts and the
// read-back shows the state NOT achieved — the last conflict is surfaced, never masked.
func TestRuleSetGrantRBACConflictStateNotAchievedFailsClosed(t *testing.T) {
	conflict := conflictBody(rbacConflictTestDetail)
	g, writes := newRBACConflictBuilder(t, []string{conflict, conflict, conflict, conflict}, `[{"value":"account_admin"}]`)

	err := runRuleSetGrant(g, testRuleSets())
	if err == nil {
		t.Fatal("Grant with an unresolved RBAC conflict succeeded, want error")
	}
	if *writes != 4 {
		t.Errorf("rule-set write calls = %d, want 4 (initial + 3 retries)", *writes)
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
	g, writes := newRBACConflictBuilder(t, []string{conflictBody(databricks.AlreadyExists)}, `[{"value":"account_admin"}]`)

	if err := runRuleSetGrant(g, testRuleSets()); err != nil {
		t.Fatalf("Grant on an AlreadyExists 409 returned error: %v", err)
	}
	if *writes != 1 {
		t.Errorf("rule-set write calls = %d, want 1 (no retries)", *writes)
	}
}

// TestRuleSetNonRBACConflict409NoRetry: a 409 that is neither AlreadyExists nor the RBAC
// marker is a hard error with exactly one write call — never retried.
func TestRuleSetNonRBACConflict409NoRetry(t *testing.T) {
	g, writes := newRBACConflictBuilder(t, []string{conflictBody("some other conflict")}, `[{"value":"account_admin"}]`)

	err := runRuleSetGrant(g, testRuleSets())
	if err == nil {
		t.Fatal("Grant on an unrelated 409 succeeded, want error")
	}
	if *writes != 1 {
		t.Errorf("rule-set write calls = %d, want 1 (no retries)", *writes)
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
	conflict := conflictBody(rbacConflictTestDetail)
	g, writes := newRBACConflictBuilder(t, []string{conflict, conflict, conflict, conflict}, `[{"value":"`+groupManagerEntitlement+`"}]`)

	err := g.updateRuleSetsResolvingConflict(context.Background(), "", "g-target", testRuleSets(), func() (bool, error) {
		return false, errors.New("read-back exploded")
	})
	if err == nil {
		t.Fatal("Grant with a failing read-back succeeded, want error")
	}
	if !strings.HasPrefix(err.Error(), "databricks-connector: failed to read back rule sets for group g-target: ") {
		t.Errorf("error %q does not name the failed read-back", err)
	}
	if *writes != 4 {
		t.Errorf("rule-set write calls = %d, want 4 (initial + 3 retries)", *writes)
	}
}
