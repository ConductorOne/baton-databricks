package connector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/conductorone/baton-databricks/pkg/databricks"
)

// rbacConflictDetailMarker is the Detail prefix Databricks returns on a 409 when the RBAC
// store hits a consistency conflict right after a prior write (ticket CXH-2568 case 2).
const rbacConflictDetailMarker = "Internal RBAC store resource conflict"

// updateRuleSetsResolvingConflict writes the group's rule sets and resolves the transient
// 409s the rule-set API answers right after a prior write:
//   - success → nil;
//   - 409 Detail == databricks.AlreadyExists → the rule set already exists, so the write is
//     reported as success with zero retries;
//   - 409 Detail prefixed with rbacConflictDetailMarker → on the FIRST marker conflict the
//     rule sets are re-listed fresh (ListRuleSetsNoCache, which also refreshes the client's
//     etag) and rebase re-applies the caller's intended change onto that fresh state before
//     the retries, because a body built from a cached pre-write list carries a stale etag no
//     retry can converge; the write is then retried up to 3 times (1s/2s/4s backoff, at most
//     4 write calls total); a retry 409 Detail == databricks.AlreadyExists is also reported
//     as success — a concurrent actor created the role's rule set, the same resolution the
//     first-write case encodes; if every retry still conflicts, alreadyApplied() decides the
//     outcome — true reports success, false (or an error, fail closed) fails.
//   - any other error is returned untouched, never retried.
//
// alreadyApplied reads back the group's current rule sets (cache bypassed, so the read
// decides the outcome on fresh state) and reports whether the intended change is already in
// place, so a stale-conflict 409 is never masked as success unless the desired state is
// really there.
func (g *groupBuilder) updateRuleSetsResolvingConflict(
	ctx context.Context,
	workspaceId, groupId string,
	ruleSets []databricks.RuleSet,
	rebase func([]databricks.RuleSet) []databricks.RuleSet,
	alreadyApplied func() (bool, error),
) error {
	_, err := g.client.UpdateRuleSets(ctx, workspaceId, GroupsType, groupId, ruleSets)
	if err == nil {
		return nil
	}

	var apiErr *databricks.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusConflict {
		return fmt.Errorf("databricks-connector: failed to update rule sets for group %s: %w", groupId, err)
	}

	if apiErr.Detail == databricks.AlreadyExists {
		return nil
	}

	if !strings.HasPrefix(apiErr.Detail, rbacConflictDetailMarker) {
		return fmt.Errorf("databricks-connector: failed to update rule sets for group %s: %w", groupId, err)
	}

	backoff := time.Second
	for attempt := range 3 {
		select {
		case <-ctx.Done():
			return fmt.Errorf("databricks-connector: failed to update rule sets for group %s: %w", groupId, ctx.Err())
		case <-time.After(backoff):
		}
		backoff *= 2

		if attempt == 0 {
			// The RBAC store may have moved on between the caller's read and this conflict
			// write, so the caller's body carries an etag no retry can converge against:
			// re-list fresh and re-apply the intended change to the current state before
			// the first retry.
			fresh, _, ferr := g.client.ListRuleSetsNoCache(ctx, workspaceId, GroupsType, groupId)
			if ferr != nil {
				return fmt.Errorf("databricks-connector: failed to re-list rule sets for group %s: %w", groupId, ferr)
			}
			ruleSets = rebase(fresh)
		}

		_, err = g.client.UpdateRuleSets(ctx, workspaceId, GroupsType, groupId, ruleSets)
		if err == nil {
			return nil
		}
		if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusConflict {
			return fmt.Errorf("databricks-connector: failed to update rule sets for group %s: %w", groupId, err)
		}
		if apiErr.Detail == databricks.AlreadyExists {
			// a concurrent actor created the role's rule set between the re-list and this
			// retry write — the same resolution the first-write case encodes
			return nil
		}
		if !strings.HasPrefix(apiErr.Detail, rbacConflictDetailMarker) {
			return fmt.Errorf("databricks-connector: failed to update rule sets for group %s: %w", groupId, err)
		}
	}
	lastErr := err

	applied, err := alreadyApplied()
	if err != nil {
		return fmt.Errorf("databricks-connector: failed to read back rule sets for group %s: %w", groupId, err)
	}
	if applied {
		return nil
	}

	return fmt.Errorf("databricks-connector: failed to update rule sets for group %s: %w", groupId, lastErr)
}
