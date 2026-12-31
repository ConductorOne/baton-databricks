package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/conductorone/baton-databricks/pkg/databricks"
	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	"github.com/conductorone/baton-sdk/pkg/pagination"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"github.com/conductorone/baton-sdk/pkg/types/sessions"
	"github.com/conductorone/baton-sdk/pkg/uhttp"
	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// profileKeySchemaOwner carries the parent schema's owner, which is one of the
// things that makes a table's or a volume's privilege read complete. Grants is
// handed only the table, so List writes it down.
const profileKeySchemaOwner = "schema_owner"

// schemaChildRoute is the workspace a schema's tables or volumes are listed through,
// carried in the page token so later pages neither re-resolve it nor re-prove the
// parent listing. The owners ride along for each resource's profile.
type schemaChildRoute struct {
	Workspace      string `json:"w"`
	WorkspaceID    string `json:"i"`
	WorkspaceName  string `json:"n"`
	MetastoreOwner string `json:"o"`
	CatalogOwner   string `json:"c"`
	SchemaOwner    string `json:"s"`
}

// schemaChildScope is what the tables and volumes of a schema are read with.
type schemaChildScope struct {
	client     *databricks.Client
	clientID   string
	workspaces map[string]struct{}
}

// listSchemaChildren pages the tables or volumes of a schema, through a workspace
// proved to list every one of them, calling fetch per page. The owners that proof
// learns are written onto each resource, so Grants skips it.
func listSchemaChildren(
	ctx context.Context,
	scope schemaChildScope,
	resourceType *v2.ResourceType,
	parentResourceID *v2.ResourceId,
	attr rs.SyncOpAttrs,
	fetch func(ctx context.Context, route schemaChildRoute, metastoreID, catalogName, schemaName, pageToken string) (
		[]*v2.Resource, string, *v2.RateLimitDescription, error),
) ([]*v2.Resource, *rs.SyncOpResults, error) {
	ctx = context.WithValue(ctx, syncSessionKey{}, attr.Session)
	noun := resourceType.Id
	if parentResourceID.GetResourceType() != schemaResourceType.Id {
		return nil, nil, nil
	}

	metastoreID, catalogName, schemaName, err := parseSchemaID(parentResourceID.GetResource())
	if err != nil {
		return nil, nil, err
	}
	// The schema syncer leaves Databricks' own read-only schema out, so nothing
	// under it is ever synced either.
	if schemaName == informationSchema {
		return nil, nil, nil
	}

	annos := annotations.Annotations{}
	bag := &pagination.Bag{}
	if err := bag.Unmarshal(attr.PageToken.Token); err != nil {
		return nil, nil, status.Errorf(codes.InvalidArgument, "databricks-connector: invalid %s page token: %v", noun, err)
	}

	if bag.Current() == nil {
		if err := pushSchemaChildRoute(ctx, scope, resourceType,
			metastoreID, catalogName, schemaName, attr.Session, bag, &annos); err != nil {
			return nil, &rs.SyncOpResults{Annotations: annos}, err
		}
		if bag.Current() == nil {
			ctxzap.Extract(ctx).Debug("databricks-connector: no workspace in sync scope lists the schema; listing none of its children",
				zap.String("resource_type", resourceType.Id),
				zap.String("schema", parentResourceID.GetResource()))

			return nil, &rs.SyncOpResults{Annotations: annos}, nil
		}
	}

	var route schemaChildRoute
	if err := json.Unmarshal([]byte(bag.ResourceID()), &route); err != nil {
		return nil, nil, status.Errorf(codes.InvalidArgument, "databricks-connector: invalid %s page token: %v", noun, err)
	}

	rv, next, rateLimit, err := fetch(ctx, route, metastoreID, catalogName, schemaName, bag.PageToken())
	noteRateLimit(&annos, rateLimit)
	if err != nil {
		return nil, &rs.SyncOpResults{Annotations: annos},
			schemaChildListingError(noun, catalogName+schemaNameSeparator+schemaName, route.Workspace, err)
	}

	if next != "" && next == bag.PageToken() {
		return nil, &rs.SyncOpResults{Annotations: annos}, status.Errorf(codes.Internal,
			"databricks-connector: listing the %ss of schema %s.%s repeated page token %q", noun, catalogName, schemaName, next)
	}

	nextToken, err := bag.NextToken(next)
	if err != nil {
		return nil, &rs.SyncOpResults{Annotations: annos}, err
	}

	return rv, &rs.SyncOpResults{Annotations: annos, NextPageToken: nextToken}, nil
}

// childListRemedy is what a refusal that happens after the ownership gate tells
// the operator to fix. The gate itself reports catalogListRemedy.
const childListRemedy = "this service principal must be able to use that workspace, the catalog must be bound to it, " +
	"and this service principal must be able to read the schema"

// pushSchemaChildRoute records a workspace that can list every table or volume of the
// schema. Pushing nothing empties the listing. That happens when no workspace has a
// route, when the first workspace that serves the catalog reports the schema gone, or
// when every workspace reports the catalog gone and none refuses. A standing refusal
// is an error instead.
func pushSchemaChildRoute(
	ctx context.Context,
	scope schemaChildScope,
	resourceType *v2.ResourceType,
	metastoreID, catalogName, schemaName string,
	store sessions.SessionStore,
	bag *pagination.Bag,
	annos *annotations.Annotations,
) error {
	client, clientID, noun := scope.client, scope.clientID, resourceType.Id
	routes, err := catalogRoutes(ctx, client, scope.workspaces, metastoreID, store, annos)
	if err != nil {
		return err
	}
	if len(routes) == 0 {
		// Emitting nothing is what deletes, so it is reserved for the case where
		// the catalog syncer read the same empty list and emitted no parent either.
		return nil
	}

	owner := routes[0].MetastoreOwner
	// The catalog List and schemaBuilder.pushRoute refuse the same caller earlier in a
	// full sync; this repeats the check so no other call path into this builder can
	// emit a partial list.
	if err := requireMetastoreOwner(ctx, client, clientID, owner,
		fmt.Sprintf("every %s of schema %s.%s in metastore %s", noun, catalogName, schemaName, metastoreID), annos); err != nil {
		return err
	}

	usable, err := workspacesFromRoutes(routes)
	if err != nil {
		return err
	}

	fullName := catalogName + schemaNameSeparator + schemaName
	var sawCatalog, sawGone, sawForeign bool
	var lastDeny error
	for _, workspace := range usable {
		catalog, err := catalogThrough(ctx, client, workspace.DeploymentName, metastoreID, catalogName, annos)
		if err != nil {
			// A bare 404 reaches the SDK as a warning, so the children would be emitted as
			// none and C1 would delete them. A bare 404 or a refusal from one workspace says
			// nothing about the schema below it, so the walk goes on instead.
			if errors.Is(err, errCatalogGone) {
				sawGone = true

				continue
			}
			if deniesTrust(err) {
				lastDeny = err

				continue
			}

			return err
		}
		if catalog == nil {
			// A catalog of another metastore is an answer, not an absence, so it
			// cannot stand in for proof that this metastore's catalog is gone.
			sawForeign = true

			continue
		}
		sawCatalog = true

		route := schemaChildRoute{
			Workspace:      workspace.DeploymentName,
			WorkspaceID:    strconv.Itoa(workspace.ID),
			WorkspaceName:  workspace.Name,
			MetastoreOwner: owner,
			CatalogOwner:   catalog.Owner,
		}
		schema, err := schemaThrough(ctx, client, route.Workspace, catalogName, schemaName, annos)
		// A schema named as missing is read like one absent from the listing:
		// proof of deletion only for a caller that sees the whole catalog.
		if errors.Is(err, errSchemaGone) {
			schema, err = nil, nil
		}
		if err != nil {
			// A workspace that refuses the schema read says nothing about the ones
			// that have not been asked yet, so the walk goes on as it does for the
			// catalog read above.
			if deniesTrust(err) {
				lastDeny = err

				continue
			}

			return err
		}
		if schema == nil {
			ctxzap.Extract(ctx).Debug("databricks-connector: the schema is no longer there; listing none of its children",
				zap.String("resource_type", resourceType.Id),
				zap.String("schema", fullName),
				zap.String("workspace", route.Workspace))

			return nil
		}
		route.SchemaOwner = schema.Owner

		encoded, err := json.Marshal(route)
		if err != nil {
			return err
		}
		bag.Push(pagination.PageState{ResourceTypeID: resourceType.Id, ResourceID: string(encoded)})

		return nil
	}
	if !sawCatalog {
		// Every workspace answered that the catalog is gone, with no refusal and no foreign catalog.
		if sawGone && lastDeny == nil && !sawForeign {
			return nil
		}
		msg := fmt.Sprintf("databricks-connector: no workspace in sync scope lists catalog %s of metastore %s", catalogName, metastoreID)
		if lastDeny != nil {
			msg = fmt.Sprintf("%s: %s", msg, lastDeny.Error())
		}

		return status.Errorf(codes.FailedPrecondition, "%s", msg)
	}

	return status.Errorf(codes.PermissionDenied,
		"databricks-connector: cannot list every %s in schema %s; %s", noun, fullName, childListRemedy)
}

// schemaChildListingError reads a workspace that refuses the listing as unknown,
// not as listing nothing: a short list would read as deletions in C1, and the SDK
// reads a NotFound as a securable with no children.
func schemaChildListingError(noun, schemaFullName, workspace string, err error) error {
	switch apiStatus(err) {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		return uhttp.WrapErrors(codes.FailedPrecondition,
			fmt.Sprintf("databricks-connector: the %ss of schema %s cannot be listed through workspace %s, "+
				"so which of them are in scope is unknown; %s", noun, schemaFullName, workspace, childListRemedy),
			err)
	}

	return fmt.Errorf("databricks-connector: failed to list the %ss of schema %s through workspace %s: %w",
		noun, schemaFullName, workspace, err)
}

// schemaChildResourceID keys a table or a volume by its metastore and its dotted
// full name, which extends the schema's "{metastore_id}::{catalog}.{schema}".
func schemaChildResourceID(metastoreID, catalogName, schemaName, name string) string {
	return metastoreID + securableKeySeparator +
		strings.Join([]string{catalogName, schemaName, name}, schemaNameSeparator)
}

// parseSchemaChildID reads a table or volume resource id,
// "{metastore_id}::{catalog}.{schema}.{name}".
func parseSchemaChildID(resourceID, noun string) (string, string, string, string, error) {
	invalid := status.Errorf(codes.InvalidArgument, "databricks-connector: invalid %s resource id %q", noun, resourceID)

	metastoreID, fullName, ok := strings.Cut(resourceID, securableKeySeparator)
	if !ok {
		return "", "", "", "", invalid
	}

	parts := strings.Split(fullName, schemaNameSeparator)
	if len(parts) != 3 || metastoreID == "" || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", "", "", "", invalid
	}

	return metastoreID, parts[0], parts[1], parts[2], nil
}

// schemaChildProfile is what every table and volume carries, before the level
// adds its own name and type.
func schemaChildProfile(metastoreID, catalogName, schemaName, fullName, owner, securableType string, route schemaChildRoute) map[string]any {
	return map[string]any{
		profileKeyMetastoreID:    metastoreID,
		profileKeyMetastoreOwner: route.MetastoreOwner,
		profileKeyFullName:       fullName,
		profileKeyCatalogName:    catalogName,
		profileKeyCatalogOwner:   route.CatalogOwner,
		profileKeySchemaName:     schemaName,
		profileKeySchemaOwner:    route.SchemaOwner,
		profileKeyOwner:          owner,
		profileKeySecurableType:  securableType,
		profileKeyWorkspace:      route.Workspace,
		profileKeyWorkspaceID:    route.WorkspaceID,
		profileKeyWorkspaceName:  route.WorkspaceName,
	}
}

// schemaChildGrantsAreTrustworthy is true for an owner of the table or volume,
// its schema, its catalog or the metastore, for a holder of MANAGE on any of
// those, or for a direct Admin when the workspace admins group owns the catalog.
func schemaChildGrantsAreTrustworthy(
	ctx context.Context,
	client *databricks.Client,
	trust securableTrust,
	securableType string,
	annos *annotations.Annotations,
) (bool, error) {
	catalogOwner := trust.parentOwner
	// An owner holds every privilege implicitly, which is not reported as a grant.
	if ownsPrincipal(trust.ownPrincipal, catalogOwner) ||
		ownsPrincipal(trust.ownPrincipal, trust.schemaOwner) ||
		ownsPrincipal(trust.ownPrincipal, trust.owner) {
		return true, nil
	}
	owns, err := ownsMetastore(ctx, client, trust.ownPrincipal, trust.metastoreOwner, annos)
	if err != nil || owns {
		return owns, err
	}

	// The workspace admins group acts as the owner for a direct Admin of its workspace.
	if ownerWorkspaceID, ok := catalogAdminWorkspaceID(catalogOwner); ok {
		admin, err := isWorkspaceAdmin(ctx, client, trust.ownPrincipal, ownerWorkspaceID, annos)
		if err != nil || admin {
			return admin, err
		}
	}

	// MANAGE on the securable, its schema or its catalog makes the privilege
	// list complete, and one effective read reports all three.
	return holdsEffectivePrivilegeOn(ctx, client, trust, securableType, managePrivilege, annos)
}

// liveChildRoute rebuilds the route and the owners above a table or a volume from what
// Databricks reports now, rather than from the profile an earlier sync wrote.
func liveChildRoute(
	ctx context.Context,
	client *databricks.Client,
	clientID string,
	workspaces map[string]struct{},
	resource *v2.Resource,
	metastoreID, catalogName, schemaName string,
	annos *annotations.Annotations,
) (schemaChildRoute, error) {
	owner, err := metastoreOwner(ctx, client, metastoreID, annos)
	if err != nil {
		return schemaChildRoute{}, err
	}

	route, catalog, err := liveCatalogRoute(ctx, client, clientID, workspaces, resource, metastoreID, catalogName, owner,
		fmt.Sprintf("to write catalog %s through", catalogName), annos)
	if err != nil {
		return schemaChildRoute{}, err
	}

	fullName := catalogName + schemaNameSeparator + schemaName
	schema, rateLimit, err := client.GetSchema(ctx, route.Workspace, fullName)
	noteRateLimit(annos, rateLimit)
	if err != nil {
		// Only Databricks naming the securable proves it gone; an unbound workspace
		// refuses with 403, and reading that as an absence would report a false revoke.
		if databricks.IsSecurableGone(err, errorCodeSchemaGone, errorCodeCatalogGone) {
			return schemaChildRoute{}, errSecurableGone
		}

		return schemaChildRoute{}, refuseUnreadable(fmt.Sprintf(
			"databricks-connector: failed to read schema %s through workspace %s", fullName, route.Workspace), err)
	}

	return schemaChildRoute{
		Workspace:      route.Workspace,
		WorkspaceID:    route.WorkspaceID,
		WorkspaceName:  route.WorkspaceName,
		MetastoreOwner: owner,
		CatalogOwner:   catalog.Owner,
		SchemaOwner:    schema.Owner,
	}, nil
}

// childEntitlementOnLiveRoute rebuilds the entitlement's table or volume from what
// Databricks reports now: the four owners the trust check short-circuits on ride on the
// profile, where they can be hours old. read is the level's own leaf read.
func childEntitlementOnLiveRoute(
	ctx context.Context,
	client *databricks.Client,
	clientID string,
	workspaces map[string]struct{},
	noun string,
	entitlement *v2.Entitlement,
	annos *annotations.Annotations,
	read func(ctx context.Context, route schemaChildRoute, metastoreID, catalogName, schemaName, name string,
		parent *v2.ResourceId, annos *annotations.Annotations) (*v2.Resource, error),
) (*v2.Entitlement, error) {
	resource := entitlement.GetResource()
	metastoreID, catalogName, schemaName, name, err := parseSchemaChildID(resource.GetId().GetResource(), noun)
	if err != nil {
		return nil, err
	}

	route, err := liveChildRoute(ctx, client, clientID, workspaces, resource, metastoreID, catalogName, schemaName, annos)
	if err != nil {
		return nil, err
	}

	routed, err := read(ctx, route, metastoreID, catalogName, schemaName, name, resource.GetParentResourceId(), annos)
	if err != nil {
		return nil, err
	}

	copyEntitlement, ok := proto.Clone(entitlement).(*v2.Entitlement)
	if !ok {
		return nil, status.Errorf(codes.Internal, "databricks-connector: cannot copy the %s entitlement", noun)
	}
	copyEntitlement.Resource = routed

	return copyEntitlement, nil
}

// schemaChildIsGone reports whether a table or volume is gone.
// A parent named missing is proof, and the leaf is not read.
// After the parent answers 200, a 404 on the leaf is also proof.
// A refusal, or a 404 without a gone code, leaves the absence unproven.
func schemaChildIsGone(
	ctx context.Context,
	client *databricks.Client,
	noun, fullName, workspace string,
	annos *annotations.Annotations,
	readSecurable func(ctx context.Context, workspace, fullName string) (*v2.RateLimitDescription, error),
) (bool, error) {
	cut := strings.LastIndex(fullName, schemaNameSeparator)
	if cut <= 0 {
		return false, status.Errorf(codes.InvalidArgument,
			"databricks-connector: %s %s has no parent schema in its name", noun, fullName)
	}
	schemaFullName := fullName[:cut]

	_, rateLimit, err := client.GetSchema(ctx, workspace, schemaFullName)
	noteRateLimit(annos, rateLimit)
	if err != nil {
		// Schemas and catalogs are metastore-wide, so a parent Databricks names as
		// missing holds no table or volume on any workspace.
		if databricks.IsSecurableGone(err, errorCodeSchemaGone, errorCodeCatalogGone) {
			return true, nil
		}

		return false, fmt.Errorf(
			"databricks-connector: workspace %s does not answer for schema %s, so a %s missing there cannot be told from one it cannot serve: %w",
			workspace, schemaFullName, noun, err)
	}

	rateLimit, err = readSecurable(ctx, workspace, fullName)
	noteRateLimit(annos, rateLimit)
	switch {
	case err == nil:
		return false, nil
	case apiStatus(err) == http.StatusNotFound:
		// The workspace serves the parent and still has no such securable.
		return true, nil
	}

	return false, err
}
