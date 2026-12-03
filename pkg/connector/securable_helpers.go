package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/conductorone/baton-databricks/pkg/databricks"
	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	"github.com/conductorone/baton-sdk/pkg/types/grant"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"github.com/conductorone/baton-sdk/pkg/uhttp"
	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// securableKeySeparator keys a securable by its metastore. It is not a dot: a
// securable's full name is already dot-separated.
const securableKeySeparator = "::"

// securableOps is what the shared securable path needs: the client, the
// connector's own principal, which principal types the sync emits, and the
// level that decides the rules. Each builder embeds one, so the three shared
// operations read as methods on the builder rather than as calls taking the
// same four arguments every time.
type securableOps struct {
	client   *databricks.Client
	clientID string
	sync     syncPrincipals
	level    securableLevel
}

// securableLevel is the only thing the permissions endpoint needs to tell one
// Unity Catalog level from another: how a resource id addresses the securable,
// what it can be granted, and what a refusal tells the operator.
type securableLevel struct {
	// securableType is the endpoint path segment, lowercase. It is not the
	// uppercase securable_type a listed securable carries.
	securableType string

	// noun names the level in operator-facing messages.
	noun string

	privileges []string

	// writeRemedy is what a 403 on the PATCH tells the operator.
	writeRemedy string

	// trustRemedy is what a refusal to report a privilege list the connector
	// cannot fully read tells the operator.
	trustRemedy string

	// permissionsName turns a resource id into the name the endpoint addresses
	// the securable by.
	permissionsName func(resourceID string) (string, error)

	// goneErrorCodes are the error_code values Databricks returns when the
	// securable, or a parent of it, no longer exists. They are the only proof
	// of absence: an unbound or unprivileged workspace answers 404 too.
	goneErrorCodes []string

	// trusts reports whether the connector reads every privilege assignment on
	// the securable. What proves that differs per level, so the rule travels
	// with the level rather than being decided by the shared path.
	trusts func(ctx context.Context, client *databricks.Client, trust securableTrust, annos *annotations.Annotations) (bool, error)

	// listProvesTrust is true when List already refused every securable whose
	// privilege list is partial, so Grants does not prove it again. False is
	// the safe default: the check runs on the first page of Grants.
	listProvesTrust bool

	// workspaceGroupsReadOnly refuses a Grant or Revoke for a workspace-local
	// group: Databricks does not let a revoked privilege be granted back to it.
	workspaceGroupsReadOnly bool
}

// localPrincipalResolver maps a privilege row to a principal the account plane
// does not know. A nil id with no error leaves the row to the account resolver.
type localPrincipalResolver interface {
	resolve(ctx context.Context, assignment databricks.PrivilegeAssignment) (*v2.ResourceId, error)
}

// securableTrust is what the per-level rules read to settle a privilege list:
// who the connector authenticates as, who owns the securable and the metastore
// above it, and where the read is addressed.
type securableTrust struct {
	// ownPrincipal is the applicationId of the connector's service principal.
	ownPrincipal string

	owner string

	// metastoreOwner is empty on a metastore, whose own owner is in owner.
	metastoreOwner string

	fullName    string
	workspace   string
	workspaceID string
}

// ensureGrantsAreTrustworthy refuses the call unless the privilege list is
// complete. Databricks returns HTTP 200 with a partial list, and reporting it
// would make ConductorOne revoke the rest. The check is not cached.
func ensureGrantsAreTrustworthy(
	ctx context.Context,
	client *databricks.Client,
	clientID string,
	level securableLevel,
	resource *v2.Resource,
	fullName, workspace string,
	annos *annotations.Annotations,
) error {
	profile := rs.GetProfile(resource)
	owner, _ := rs.GetProfileStringValue(profile, profileKeyOwner)
	metastoreOwner, _ := rs.GetProfileStringValue(profile, profileKeyMetastoreOwner)
	workspaceID, _ := rs.GetProfileStringValue(profile, profileKeyWorkspaceID)

	trustworthy, err := level.trusts(ctx, client, securableTrust{
		ownPrincipal:   clientID,
		owner:          owner,
		metastoreOwner: metastoreOwner,
		fullName:       fullName,
		workspace:      workspace,
		workspaceID:    workspaceID,
	}, annos)
	if err != nil {
		return err
	}
	if !trustworthy {
		return status.Errorf(codes.PermissionDenied,
			"databricks-connector: cannot read every privilege on %s %s through workspace %s; %s",
			level.noun, fullName, workspace, level.trustRemedy)
	}

	return nil
}

// syncGrants emits the privileges held on one securable, plus its owner.
// The workspace comes off the profile the last List wrote: every Unity Catalog
// read is addressed to a workspace host, and resolving one here would be an
// account-plane round trip per securable. newLocal, when set, builds a resolver
// for the workspace admins alias rows of this page; their grants are immutable.
func (o securableOps) syncGrants(
	ctx context.Context,
	resource *v2.Resource,
	attr rs.SyncOpAttrs,
	newLocal func(annos *annotations.Annotations) localPrincipalResolver,
) ([]*v2.Grant, *rs.SyncOpResults, error) {
	client, clientID, sync, level := o.client, o.clientID, o.sync, o.level
	l := ctxzap.Extract(ctx)
	resourceID := resource.GetId().GetResource()
	fullName, err := level.permissionsName(resourceID)
	if err != nil {
		return nil, nil, err
	}

	profile := rs.GetProfile(resource)
	workspace, _ := rs.GetProfileStringValue(profile, profileKeyWorkspace)
	if workspace == "" {
		return nil, nil, status.Errorf(codes.FailedPrecondition,
			"databricks-connector: %s %s has no workspace on its profile", level.noun, fullName)
	}

	annos := annotations.Annotations{}
	pageToken := attr.PageToken.Token
	if pageToken == "" && !level.listProvesTrust {
		if err := ensureGrantsAreTrustworthy(ctx, client, clientID, level, resource, fullName, workspace, &annos); err != nil {
			return nil, &rs.SyncOpResults{Annotations: annos}, err
		}
	}

	assignments, nextPageToken, rateLimit, err := client.ListPermissions(ctx, workspace, level.securableType, fullName, "", pageToken)
	noteRateLimit(&annos, rateLimit)
	if err != nil {
		// A securable deleted between List and this read is not a failed sync.
		// Only a level that names its gone codes can reach this: with none,
		// IsSecurableGone is false and every 404 still refuses the read.
		if databricks.IsSecurableGone(err, level.goneErrorCodes...) {
			return nil, &rs.SyncOpResults{Annotations: annos}, nil
		}
		return nil, &rs.SyncOpResults{Annotations: annos}, refuseUnreadable(fmt.Sprintf(
			"databricks-connector: failed to list permissions on %s %s through workspace %s", level.noun, fullName, workspace), err)
	}

	resolver := newPrincipalResolver(client, &annos)
	var local localPrincipalResolver
	if newLocal != nil {
		local = newLocal(&annos)
	}
	var rv []*v2.Grant
	for _, assignment := range assignments {
		// The alias names its own workspace, so resolving it first answers without the
		// three account lookups that would always miss. It answers nothing when the
		// workspace is out of scope or CANCELLING, has no admins group or carries another
		// name, and the account resolver still runs for those rows. A workspace that can
		// still become RUNNING fails the page.
		var principalId *v2.ResourceId
		workspaceAdmin := false
		if local != nil && strings.HasPrefix(assignment.Principal, workspaceAdminsPrefix) {
			principalId, err = local.resolve(ctx, assignment)
			if err != nil {
				return nil, &rs.SyncOpResults{Annotations: annos}, err
			}
			workspaceAdmin = principalId != nil
		}
		if principalId == nil {
			principalId, err = resolver.resolve(ctx, assignment.PrincipalID.String(), assignment.Principal)
			if err != nil {
				return nil, &rs.SyncOpResults{Annotations: annos}, fmt.Errorf("databricks-connector: %w", err)
			}
		}
		if principalId == nil {
			l.Debug("databricks-connector: skipping a grant whose principal does not resolve",
				zap.String("securable", resourceID),
				zap.String("principal", assignment.Principal),
				zap.String("principal_id", assignment.PrincipalID.String()))

			continue
		}
		if !emitPrincipal(sync, principalId.GetResourceType()) {
			continue
		}

		options := groupSecurableGrantOptions(principalId)
		if workspaceAdmin {
			options = append(options, grant.WithAnnotation(&v2.GrantImmutable{}))
		}
		for _, privilege := range assignment.Privileges {
			if !slices.Contains(level.privileges, privilege) {
				// A privilege Databricks added after this connector shipped is not
				// an entitlement, so it cannot be emitted. Say so rather than
				// dropping it without a trace.
				l.Debug("databricks-connector: the securable reports a privilege this connector does not model",
					zap.String("securable", resourceID),
					zap.String("privilege", privilege))

				continue
			}
			rv = append(rv, grant.NewGrant(resource, privilege, principalId, options...))
		}
	}

	// The owner is emitted once, with the first page.
	if owner, _ := rs.GetProfileStringValue(profile, profileKeyOwner); pageToken == "" && owner != "" {
		principalId, err := resolver.resolve(ctx, "", owner)
		if err != nil {
			return nil, &rs.SyncOpResults{Annotations: annos}, fmt.Errorf("databricks-connector: %w", err)
		}
		if principalId != nil && emitPrincipal(sync, principalId.GetResourceType()) {
			options := append(groupSecurableGrantOptions(principalId), grant.WithAnnotation(&v2.GrantImmutable{}))
			rv = append(rv, grant.NewGrant(resource, ownerEntitlement, principalId, options...))
		}
	}

	if nextPageToken != "" && nextPageToken == pageToken {
		return nil, &rs.SyncOpResults{Annotations: annos}, status.Errorf(codes.Internal,
			"databricks-connector: listing privileges on %s %s repeated page token %q", level.noun, fullName, nextPageToken)
	}

	return rv, &rs.SyncOpResults{Annotations: annos, NextPageToken: nextPageToken}, nil
}

// change is one validated Grant or Revoke, resolved down to what the PATCH needs.
type change struct {
	level         securableLevel
	fullName      string
	workspace     string
	privilege     string
	scimID        string
	principalName string
}

// resolveChange validates a Grant/Revoke and resolves what the PATCH needs.
func resolveChange(
	ctx context.Context,
	client *databricks.Client,
	clientID string,
	level securableLevel,
	principalID *v2.ResourceId,
	entitlement *v2.Entitlement,
	isGrant bool,
	annos *annotations.Annotations,
) (change, error) {
	if !isValidPrincipal(principalID) {
		return change{}, status.Errorf(codes.InvalidArgument,
			"databricks-connector: only users, groups and service principals can hold a %s privilege, got %s",
			level.noun, principalID.GetResourceType())
	}
	if level.workspaceGroupsReadOnly && principalID.GetResourceType() == groupResourceType.Id {
		parent, _, err := parseResourceId(principalID.GetResource())
		if err != nil {
			return change{}, fmt.Errorf("databricks-connector: failed to parse group resource id: %w", err)
		}
		if parent.GetResourceType() == workspaceResourceType.Id {
			return change{}, status.Errorf(codes.FailedPrecondition,
				"databricks-connector: %s privileges held by workspace-local groups are read-only; manage them in Databricks", level.noun)
		}
	}

	resource := entitlement.GetResource()
	fullName, err := level.permissionsName(resource.GetId().GetResource())
	if err != nil {
		return change{}, err
	}

	privilege, err := parseEntitlementPrivilege(entitlement.GetId())
	if err != nil {
		return change{}, err
	}
	switch {
	case privilege == ownerEntitlement:
		return change{}, status.Errorf(codes.InvalidArgument,
			"databricks-connector: %s ownership cannot be provisioned; change the owner in Databricks", level.noun)
	case slices.Contains(legacyPrivileges, strings.ToUpper(strings.TrimSpace(privilege))):
		return change{}, status.Errorf(codes.InvalidArgument,
			"databricks-connector: %s is a legacy alias Databricks rewrites; use the explicit privilege", privilege)
	case !slices.Contains(level.privileges, privilege):
		return change{}, status.Errorf(codes.InvalidArgument,
			"databricks-connector: %s is not a grantable %s privilege", privilege, level.noun)
	}

	workspace, _ := rs.GetProfileStringValue(rs.GetProfile(resource), profileKeyWorkspace)
	if workspace == "" {
		return change{}, status.Errorf(codes.FailedPrecondition,
			"databricks-connector: %s %s has no workspace on its profile", level.noun, fullName)
	}

	// A privilege list the connector cannot fully read also cannot be safely
	// written to: the PATCH would be built from the rows it is allowed to see.
	if err := ensureGrantsAreTrustworthy(ctx, client, clientID, level, resource, fullName, workspace, annos); err != nil {
		return change{}, err
	}

	scimID, err := unityPrincipalScimID(principalID)
	if err != nil {
		return change{}, fmt.Errorf("databricks-connector: %w", err)
	}

	principalName, err := unityPrincipalName(ctx, client, principalID)
	if err != nil {
		if !errors.Is(err, errPrincipalNotFound) {
			return change{}, fmt.Errorf("databricks-connector: failed to resolve principal %s: %w", principalID.GetResource(), err)
		}
		// Revoke addresses a vanished principal's rows by id.
		if isGrant {
			return change{}, status.Errorf(codes.NotFound, "databricks-connector: principal %s no longer exists in Databricks", scimID)
		}
	}

	return change{
		level:         level,
		fullName:      fullName,
		workspace:     workspace,
		privilege:     privilege,
		scimID:        scimID,
		principalName: principalName,
	}, nil
}

func (c change) matchHeld(assignments []databricks.PrivilegeAssignment) (databricks.PrivilegeAssignment, bool) {
	return matchHeldPrivilege(assignments, c.scimID, c.principalName, c.privilege)
}

// matchHeldRow finds this principal's assignment whatever it carries. The
// removal is built from the whole row, not from the one privilege being
// retired, so that a privilege the request must keep is not missed when the
// privilege being revoked is absent.
func (c change) matchHeldRow(assignments []databricks.PrivilegeAssignment) (databricks.PrivilegeAssignment, bool) {
	return matchHeldPrivilege(assignments, c.scimID, c.principalName, "")
}

func (c change) updateError(verb string, err error) error {
	if isForbiddenError(err) {
		return uhttp.WrapErrors(codes.PermissionDenied,
			fmt.Sprintf("databricks-connector: cannot %s %s on %s %s: %s",
				verb, c.privilege, c.level.noun, c.fullName, c.level.writeRemedy),
			err)
	}

	return fmt.Errorf("databricks-connector: failed to %s %s on %s %s: %w", verb, c.privilege, c.level.noun, c.fullName, err)
}

// grant adds one privilege. Databricks no-ops a PATCH it cannot apply,
// so the pre-read decides GrantAlreadyExists and the echo is the only proof the
// change landed.
func (o securableOps) grant(
	ctx context.Context,
	principal *v2.ResourceId,
	entitlement *v2.Entitlement,
) (annotations.Annotations, error) {
	client, clientID, level := o.client, o.clientID, o.level
	annos := annotations.Annotations{}
	change, err := resolveChange(ctx, client, clientID, level, principal, entitlement, true, &annos)
	if err != nil {
		return annos, err
	}

	// Read past the cache: a stale page would skip a needed PATCH.
	assignments, rateLimit, err := client.DrainPermissions(ctx, change.workspace, level.securableType, change.fullName)
	noteRateLimit(&annos, rateLimit)
	if err != nil {
		return annos, fmt.Errorf("databricks-connector: failed to read privileges on %s %s: %w", level.noun, change.fullName, err)
	}
	if _, held := change.matchHeld(assignments); held {
		annos.Update(&v2.GrantAlreadyExists{})
		return annos, nil
	}

	var echoed []databricks.PrivilegeAssignment
	rateLimit, err = client.UpdatePermissionsUntil(ctx, change.workspace, level.securableType, change.fullName,
		[]databricks.PermissionsChange{{Principal: change.principalName, Add: []string{change.privilege}}},
		func(page []databricks.PrivilegeAssignment) (bool, error) {
			echoed = append(echoed, page...)
			_, held := change.matchHeld(echoed)
			return held, nil
		})
	noteRateLimit(&annos, rateLimit)
	if err != nil {
		return annos, change.updateError("grant", err)
	}

	if _, held := change.matchHeld(echoed); !held {
		return annos, status.Errorf(codes.Internal,
			"databricks-connector: granting %s on %s %s was accepted but not applied", change.privilege, level.noun, change.fullName)
	}

	return annos, nil
}

// privilegeAllPrivileges is the one privilege the revoke path does not treat
// like the others. What it does to the rest of the row, when that was measured
// and against which levels, is in docs/docs-info.md; re-measure before relying
// on it.
const privilegeAllPrivileges = "ALL_PRIVILEGES"

// keptOnRevoke lists the privileges the revoke must grant back, so that
// retiring one entitlement does not retire the separate grants beside it. Only
// privilegeAllPrivileges keeps anything; for every other privilege the removal
// stays a plain removal. Returning a non-empty list commits the caller to
// naming the principal, and the list is taken from the row rather than from the
// privilege, so it is right even when the principal does not hold that token.
func keptOnRevoke(privilege string, held databricks.PrivilegeAssignment) []string {
	if privilege != privilegeAllPrivileges {
		return nil
	}

	kept := make([]string, 0, len(held.Privileges))
	for _, p := range held.Privileges {
		if p != privilege {
			kept = append(kept, p)
		}
	}

	return kept
}

// missingFromEcho reports which of the kept privileges the PATCH did not echo
// back. A 2xx alone does not establish that a change was applied, so the echo
// is what the caller treats as proof; the grant path reads it the same way.
func missingFromEcho(kept []string, scimID, principalName string, echo []databricks.PrivilegeAssignment) []string {
	var missing []string
	for _, privilege := range kept {
		if _, held := matchHeldPrivilege(echo, scimID, principalName, privilege); !held {
			missing = append(missing, privilege)
		}
	}

	return missing
}

// revoke removes one privilege. Databricks no-ops a privilege already
// absent, so the pre-read decides GrantAlreadyRevoked and the echo confirms the
// removal.
func (o securableOps) revoke(
	ctx context.Context,
	principal *v2.ResourceId,
	entitlement *v2.Entitlement,
) (annotations.Annotations, error) {
	client, clientID, level := o.client, o.clientID, o.level
	annos := annotations.Annotations{}
	change, err := resolveChange(ctx, client, clientID, level, principal, entitlement, false, &annos)
	if err != nil {
		return annos, err
	}

	var seen []databricks.PrivilegeAssignment
	rateLimit, err := client.ForEachUncachedPermissionsPage(ctx, change.workspace, level.securableType, change.fullName, "",
		func(page []databricks.PrivilegeAssignment) (bool, error) {
			seen = append(seen, page...)
			matched, ok := change.matchHeldRow(seen)
			// Only an id match is final; a name match may be superseded on a later page.
			return ok && change.scimID != "" && matched.PrincipalID.String() == change.scimID && change.scimID != "0", nil
		})
	noteRateLimit(&annos, rateLimit)
	if err != nil {
		// Databricks names the missing securable in error_code. That is the only
		// answer that proves it is gone, so there is nothing left to revoke: a
		// bare 404 also comes back from a workspace the securable is not bound to.
		if databricks.IsSecurableGone(err, level.goneErrorCodes...) {
			annos.Update(&v2.GrantAlreadyRevoked{})

			return annos, nil
		}

		return annos, fmt.Errorf("databricks-connector: failed to read privileges on %s %s: %w", level.noun, change.fullName, err)
	}

	// The whole row, because the removal has to carry back every privilege beside
	// the one being retired, and the row holds them whether or not it holds that
	// one. A row the read never returned is a securable the trust check already
	// refused to write to.
	held, ok := change.matchHeldRow(seen)
	kept := keptOnRevoke(change.privilege, held)
	keptName := held.Principal
	if keptName == "" {
		keptName = change.principalName
	}
	removal := databricks.PermissionsChange{Principal: change.principalName, Remove: []string{change.privilege}}
	switch heldID := held.PrincipalID.String(); {
	case len(kept) > 0 && keptName != "":
		// PermissionsChange.validate rejects an add addressed by principal id, so
		// keeping the other privileges means naming the principal the read
		// answered with.
		removal = databricks.PermissionsChange{Principal: keptName, Remove: []string{change.privilege}, Add: kept}
	case len(kept) > 0:
		return annos, status.Errorf(codes.FailedPrecondition,
			"databricks-connector: revoking %s on %s %s would also remove %s, and the principal has no name to grant them back with",
			change.privilege, level.noun, change.fullName, strings.Join(kept, ", "))
	case ok && heldID != "" && heldID != "0":
		removal = databricks.PermissionsChange{PrincipalID: held.PrincipalID, Remove: []string{change.privilege}}
	case change.principalName == "":
		removal = databricks.PermissionsChange{PrincipalID: json.Number(change.scimID), Remove: []string{change.privilege}}
	}

	result, rateLimit, err := client.UpdatePermissions(ctx, change.workspace, level.securableType, change.fullName,
		[]databricks.PermissionsChange{removal})
	noteRateLimit(&annos, rateLimit)
	if err != nil {
		return annos, change.updateError("revoke", err)
	}
	if _, stillHeld := change.matchHeld(result); stillHeld {
		return annos, status.Errorf(codes.Internal,
			"databricks-connector: revoking %s on %s %s was accepted but not applied", change.privilege, level.noun, change.fullName)
	}
	if missing := missingFromEcho(kept, change.scimID, keptName, result); len(missing) > 0 {
		return annos, status.Errorf(codes.Internal,
			"databricks-connector: revoking %s on %s %s also removed %s, which the request kept",
			change.privilege, level.noun, change.fullName, strings.Join(missing, ", "))
	}
	if !ok {
		annos.Update(&v2.GrantAlreadyRevoked{})
	}

	return annos, nil
}
