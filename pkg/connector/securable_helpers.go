package connector

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/conductorone/baton-databricks/pkg/databricks"
	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	ent "github.com/conductorone/baton-sdk/pkg/types/entitlement"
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

// withLevel returns the ops addressed at another level. A table's privilege set
// follows its table_type, so that level is decided per resource rather than once
// on the builder.
func (o securableOps) withLevel(level securableLevel) securableOps {
	o.level = level

	return o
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
	// securable, or a parent of it, no longer exists. A workspace the catalog
	// is not bound to refuses with a non-404, so a 404 without one of these
	// codes proves nothing.
	goneErrorCodes []string

	// ambiguousGoneCodes are codes that do not name the securable itself, so
	// the level's confirmGone settles them. A level that names any must also
	// set confirmGone.
	ambiguousGoneCodes []string

	// confirmGone settles an ambiguous code by reading the securable or its
	// parent. A level whose codes are all unambiguous leaves it nil.
	confirmGone func(ctx context.Context, client *databricks.Client, fullName, workspace string,
		annos *annotations.Annotations) (bool, error)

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

	parentOwner string

	schemaOwner string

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
	parentOwner, _ := rs.GetProfileStringValue(profile, profileKeyCatalogOwner)
	schemaOwner, _ := rs.GetProfileStringValue(profile, profileKeySchemaOwner)

	trustworthy, err := level.trusts(ctx, client, securableTrust{
		ownPrincipal:   clientID,
		owner:          owner,
		metastoreOwner: metastoreOwner,
		parentOwner:    parentOwner,
		schemaOwner:    schemaOwner,
		fullName:       fullName,
		workspace:      workspace,
		workspaceID:    workspaceID,
	}, annos)
	if err != nil {
		return trustReadError(ctx, client, level, fullName, workspace, err, annos)
	}
	if !trustworthy {
		return status.Errorf(codes.PermissionDenied,
			"databricks-connector: cannot read every privilege on %s %s through workspace %s; %s",
			level.noun, fullName, workspace, level.trustRemedy)
	}

	return nil
}

// trustReadError classifies the 404 a trust read left for the level. A proven
// absence reports errSecurableGone; an unproven one is refused, because read as
// an empty result C1 deletes everything the securable held.
func trustReadError(
	ctx context.Context,
	client *databricks.Client,
	level securableLevel,
	fullName, workspace string,
	err error,
	annos *annotations.Annotations,
) error {
	if !errors.Is(err, errTrustRead404) {
		return err
	}
	// Some codes do not name the securable itself, so confirmGone settles them.
	gone, confirmErr := securableIsGone(ctx, client, level, fullName, workspace, err, annos)
	if confirmErr != nil {
		return confirmErr
	}
	if gone {
		return errSecurableGone
	}

	return refuseUnreadable(fmt.Sprintf(
		"databricks-connector: cannot read whether every privilege on %s %s is visible through workspace %s",
		level.noun, fullName, workspace), err)
}

// staticSecurableOps adds StaticEntitlements to securableOps. The SDK decides a
// builder offers static entitlements by asserting the interface at runtime, so a
// builder that embedded securableOps directly would offer them whether or not its
// resource type declares SkipEntitlements. Only the levels that declare it embed
// this.
type staticSecurableOps struct {
	securableOps
}

// StaticEntitlements is one permission entitlement per privilege the level grants,
// plus ownership. The privileges and the noun come from the level.
func (o staticSecurableOps) StaticEntitlements(_ context.Context, _ rs.SyncOpAttrs) ([]*v2.Entitlement, *rs.SyncOpResults, error) {
	grantable := ent.WithGrantableTo(userResourceType, groupResourceType, servicePrincipalResourceType)
	rv := make([]*v2.Entitlement, 0, len(o.level.privileges)+1)
	for _, privilege := range o.level.privileges {
		rv = append(rv, ent.NewPermissionEntitlement(nil, privilege,
			grantable,
			ent.WithDescription(fmt.Sprintf("%s privilege on a %s in Databricks", privilege, o.level.noun)),
		))
	}

	rv = append(rv, ent.NewOwnershipEntitlement(nil, ownerEntitlement,
		ent.WithDescription(fmt.Sprintf("Owns a %s in Databricks", o.level.noun)),
	))

	return rv, nil, nil
}

// syncGrants emits the privileges held on one securable, plus its owner. The
// workspace comes off the profile the last List wrote, which saves an account-plane
// round trip per securable. newLocal resolves the immutable admins-alias rows.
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
			// The permissions read below answers a deletion the same way, so failing here
			// would fail the sync on the earlier of two reads that see it.
			if isSecurableGoneSentinel(err) {
				return nil, &rs.SyncOpResults{Annotations: annos}, nil
			}

			return nil, &rs.SyncOpResults{Annotations: annos}, err
		}
	}

	assignments, nextPageToken, rateLimit, err := client.ListPermissions(ctx, workspace, level.securableType, fullName, "", pageToken)
	noteRateLimit(&annos, rateLimit)
	if err != nil {
		gone, confirmErr := securableIsGone(ctx, client, level, fullName, workspace, err, &annos)
		if confirmErr != nil {
			return nil, &rs.SyncOpResults{Annotations: annos}, confirmErr
		}
		if gone {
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
		// A vanished principal's row is matched by the id the pre-read found.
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

// matchHeldRow finds this principal's assignment whatever it carries.
func (c change) matchHeldRow(assignments []databricks.PrivilegeAssignment) (databricks.PrivilegeAssignment, bool) {
	return matchHeldPrivilege(assignments, c.scimID, c.principalName, "")
}

// collateralRevoked compares the row before the write with the row it echoed,
// so a removal that took more than it named is reported rather than predicted.
// A privilege outside offered is left out: C1 has no entitlement to mark.
func collateralRevoked(before, after []string, revoked string, offered []string) []string {
	var lost []string
	for _, privilege := range before {
		if privilege == revoked || slices.Contains(after, privilege) || !slices.Contains(offered, privilege) {
			continue
		}

		lost = append(lost, privilege)
	}

	return lost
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
// change landed. A securable the trust check proves gone answers NotFound.
func (o securableOps) grant(
	ctx context.Context,
	principal *v2.ResourceId,
	entitlement *v2.Entitlement,
) (annotations.Annotations, error) {
	client, clientID, level := o.client, o.clientID, o.level
	annos := annotations.Annotations{}
	change, err := resolveChange(ctx, client, clientID, level, principal, entitlement, true, &annos)
	if err != nil {
		if isSecurableGoneSentinel(err) {
			return annos, status.Errorf(codes.NotFound, "databricks-connector: %s %s no longer exists",
				level.noun, entitlement.GetResource().GetId().GetResource())
		}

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
		gone, confirmErr := securableIsGone(ctx, client, level, change.fullName, change.workspace, err, &annos)
		if confirmErr != nil {
			return annos, confirmErr
		}
		if gone {
			return annos, status.Errorf(codes.NotFound, "databricks-connector: %s %s no longer exists", level.noun, change.fullName)
		}

		return annos, change.updateError("grant", err)
	}

	if _, held := change.matchHeld(echoed); !held {
		return annos, status.Errorf(codes.Internal,
			"databricks-connector: granting %s on %s %s was accepted but not applied", change.privilege, level.noun, change.fullName)
	}

	return annos, nil
}

// revoke removes one privilege. The pre-read decides GrantAlreadyRevoked, and a
// privilege it does not find is not sent as a removal. The echo confirms the
// removal, and any other privilege it took is reported as GrantsRevoked. A
// securable the trust check proves gone reports the grant already revoked rather
// than an unreadable securable.
func (o securableOps) revoke(
	ctx context.Context,
	principal *v2.ResourceId,
	entitlement *v2.Entitlement,
) (annotations.Annotations, error) {
	client, clientID, level := o.client, o.clientID, o.level
	annos := annotations.Annotations{}
	change, err := resolveChange(ctx, client, clientID, level, principal, entitlement, false, &annos)
	if err != nil {
		if isSecurableGoneSentinel(err) {
			annos.Update(&v2.GrantAlreadyRevoked{})

			return annos, nil
		}

		return annos, err
	}

	var seen []databricks.PrivilegeAssignment
	rateLimit, err := client.ForEachUncachedPermissionsPage(ctx, change.workspace, level.securableType, change.fullName, "",
		func(page []databricks.PrivilegeAssignment) (bool, error) {
			seen = append(seen, page...)
			matched, ok := change.matchHeld(seen)
			// Only an id match is final; a name match may be superseded on a later page.
			return ok && change.scimID != "" && matched.PrincipalID.String() == change.scimID && change.scimID != "0", nil
		})
	noteRateLimit(&annos, rateLimit)
	if err != nil {
		gone, confirmErr := securableIsGone(ctx, client, level, change.fullName, change.workspace, err, &annos)
		if confirmErr != nil {
			return annos, confirmErr
		}
		if gone {
			annos.Update(&v2.GrantAlreadyRevoked{})

			return annos, nil
		}

		return annos, fmt.Errorf("databricks-connector: failed to read privileges on %s %s: %w", level.noun, change.fullName, err)
	}

	held, ok := change.matchHeld(seen)
	if !ok {
		annos.Update(&v2.GrantAlreadyRevoked{})

		return annos, nil
	}

	heldRow, _ := change.matchHeldRow(seen)
	removal := databricks.PermissionsChange{Principal: change.principalName, Remove: []string{change.privilege}}
	if heldID := held.PrincipalID.String(); heldID != "" && heldID != "0" {
		removal = databricks.PermissionsChange{PrincipalID: held.PrincipalID, Remove: []string{change.privilege}}
	}

	result, rateLimit, err := client.UpdatePermissions(ctx, change.workspace, level.securableType, change.fullName,
		[]databricks.PermissionsChange{removal})
	noteRateLimit(&annos, rateLimit)
	if err != nil {
		gone, confirmErr := securableIsGone(ctx, client, level, change.fullName, change.workspace, err, &annos)
		if confirmErr != nil {
			return annos, confirmErr
		}
		if gone {
			annos.Update(&v2.GrantAlreadyRevoked{})

			return annos, nil
		}

		return annos, change.updateError("revoke", err)
	}
	if _, stillHeld := change.matchHeld(result); stillHeld {
		return annos, status.Errorf(codes.Internal,
			"databricks-connector: revoking %s on %s %s was accepted but not applied", change.privilege, level.noun, change.fullName)
	}
	echoed, _ := change.matchHeldRow(result)
	if lost := collateralRevoked(heldRow.Privileges, echoed.Privileges, change.privilege, level.privileges); len(lost) > 0 {
		grants := make([]*v2.Grant, 0, len(lost))
		for _, privilege := range lost {
			grants = append(grants, grant.NewGrant(entitlement.Resource, privilege, principal))
		}
		annos = grant.AppendGrantsRevoked(annos, grants...)
	}

	return annos, nil
}

// isSecurableGoneSentinel reports whether err is one of the sentinels for a securable
// named as missing: the shared one a trust read raises, or a per-level one.
func isSecurableGoneSentinel(err error) bool {
	return errors.Is(err, errSecurableGone) || errors.Is(err, errCatalogGone) || errors.Is(err, errMetastoreGone)
}

// securableIsGone reports whether err proves the securable no longer exists. An
// unambiguous code settles it alone; an ambiguous one is settled by confirmGone. A
// refusal of that read leaves the absence unproven, and any other failure of it is
// returned so its code is not lost.
func securableIsGone(
	ctx context.Context,
	client *databricks.Client,
	level securableLevel,
	fullName, workspace string,
	err error,
	annos *annotations.Annotations,
) (bool, error) {
	if databricks.IsSecurableGone(err, level.goneErrorCodes...) {
		return true, nil
	}
	if level.confirmGone == nil || !databricks.IsSecurableGone(err, level.ambiguousGoneCodes...) {
		return false, nil
	}

	gone, confirmErr := level.confirmGone(ctx, client, fullName, workspace, annos)
	if confirmErr == nil {
		return gone, nil
	}
	if !deniesTrust(confirmErr) {
		return false, confirmErr
	}
	ctxzap.Extract(ctx).Debug("databricks-connector: could not confirm whether the securable is gone",
		zap.String("securable", fullName),
		zap.String("workspace", workspace),
		zap.Error(confirmErr))

	return false, nil
}
