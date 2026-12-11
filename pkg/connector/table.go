package connector

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/conductorone/baton-databricks/pkg/databricks"
	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	"github.com/conductorone/baton-sdk/pkg/connectorbuilder"
	ent "github.com/conductorone/baton-sdk/pkg/types/entitlement"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ connectorbuilder.ResourceSyncerV2 = (*tableBuilder)(nil)

const (
	securableTypeTable = "TABLE"

	errorCodeTableGone = "TABLE_DOES_NOT_EXIST"

	// The canonical UPPER_SNAKE form the API answers with.
	privilegeAllPrivileges = "ALL_PRIVILEGES"
	privilegeRefresh       = "REFRESH"

	// A view and a materialized view are both securable_type "table", so
	// table_type is the only field that says which privileges apply.
	tableTypeManaged              = "MANAGED"
	tableTypeExternal             = "EXTERNAL"
	tableTypeManagedShallowClone  = "MANAGED_SHALLOW_CLONE"
	tableTypeExternalShallowClone = "EXTERNAL_SHALLOW_CLONE"
	tableTypeForeign              = "FOREIGN"
	tableTypeView                 = "VIEW"
	tableTypeMaterializedView     = "MATERIALIZED_VIEW"
	tableTypeStreamingTable       = "STREAMING_TABLE"
	tableTypeMetricView           = "METRIC_VIEW"

	profileKeyTableName = "table_name"
	profileKeyTableType = "table_type"

	tableWriteRemedy = "the connector must own the metastore, the parent catalog, the parent schema or the table, " +
		"or hold MANAGE on the table, the parent schema or the parent catalog"

	tableTrustRemedy = "the connector's service principal must own the metastore, the parent catalog, the parent schema or the table, " +
		"hold MANAGE on the table, the parent schema or the parent catalog, or be assigned Admin directly on the workspace whose " +
		"admins group owns the parent catalog"
)

// tablePrivileges is the set a real table takes. BROWSE, and everything that
// creates a securable, stop higher up.
// https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges/privileges
var tablePrivileges = []string{
	privilegeAllPrivileges,
	"APPLY_TAG",
	"DELETE",
	"INSERT",
	privilegeManage,
	"MODIFY",
	"READ_METADATA",
	"SELECT",
	"UPDATE",
}

// viewPrivileges matches the privileges reference, ALL_PRIVILEGES included.
// Grant rejects ALL_PRIVILEGES on a view and Grants still reports one already
// held. The measurement behind that split is in docs/docs-info.md.
var viewPrivileges = []string{
	privilegeAllPrivileges,
	"APPLY_TAG",
	privilegeManage,
	"READ_METADATA",
	"SELECT",
}

// A materialized view adds REFRESH to the view set. The measurement is in
// docs/docs-info.md.
var materializedViewPrivileges = append(slices.Clone(viewPrivileges), privilegeRefresh)

// A streaming table offers the set below except MODIFY, which is reported when a
// principal already holds it and is not requestable.
var streamingTablePrivileges = []string{
	privilegeAllPrivileges,
	"APPLY_TAG",
	privilegeManage,
	"MODIFY",
	"READ_METADATA",
	privilegeRefresh,
	"SELECT",
}

// A foreign table is read-only: its rows live in the federated source, so the
// DML trio and MODIFY cannot be granted on one.
// https://docs.databricks.com/aws/en/data-governance/unity-catalog/access-control/privileges-reference
var foreignTablePrivileges = slices.DeleteFunc(slices.Clone(tablePrivileges), func(privilege string) bool {
	return slices.Contains([]string{"DELETE", "INSERT", "MODIFY", "UPDATE"}, privilege)
})

// anyTablePrivileges is for a table whose variant is not knowable. REFRESH is in
// it so a held one is not dropped, and Grant still refuses to ask for it: only a
// materialized view or a streaming table accepts that write.
var anyTablePrivileges = append(slices.Clone(tablePrivileges), privilegeRefresh)

type tableBuilder struct {
	securableOps
	workspaces map[string]struct{}
}

func newTableBuilder(client *databricks.Client, clientID string, workspaces map[string]struct{}, sync syncPrincipals) *tableBuilder {
	return &tableBuilder{
		securableOps: securableOps{client: client, clientID: clientID, sync: sync, level: tableLevel(privilegesForTableType(""))},
		workspaces:   workspaces,
	}
}

func (b *tableBuilder) ResourceType(_ context.Context) *v2.ResourceType {
	return tableResourceType
}

// tablePermissionsName: the permissions endpoint addresses a table by its dotted
// full name. The metastore is carried by the host.
func tablePermissionsName(resourceID string) (string, error) {
	_, catalogName, schemaName, name, err := parseSchemaChildID(resourceID, "table")
	if err != nil {
		return "", err
	}

	return strings.Join([]string{catalogName, schemaName, name}, schemaNameSeparator), nil
}

func tableGrantsAreTrustworthy(
	ctx context.Context,
	client *databricks.Client,
	trust securableTrust,
	annos *annotations.Annotations,
) (bool, error) {
	return schemaChildGrantsAreTrustworthy(ctx, client, trust, databricks.SecurableTable, annos)
}

// tableLevel is built per table rather than declared once: table_type decides
// which privileges this one reports and accepts. See privilegesForTableType.
func tableLevel(privileges []string) securableLevel {
	return securableLevel{
		securableType:   databricks.SecurableTable,
		noun:            "table",
		privileges:      privileges,
		writeRemedy:     tableWriteRemedy,
		trustRemedy:     tableTrustRemedy,
		permissionsName: tablePermissionsName,
		trusts:          tableGrantsAreTrustworthy,
		// TABLE_DOES_NOT_EXIST is proof on its own. A parent code is settled by
		// tableIsGone: a parent named missing is proof, and the table is not read.
		goneErrorCodes:     []string{errorCodeTableGone},
		ambiguousGoneCodes: []string{errorCodeSchemaGone, errorCodeCatalogGone},
		confirmGone:        tableIsGone,
	}
}

// tableIsGone confirms the parent schema through the same workspace before it
// believes a 404 that named a parent rather than the table.
func tableIsGone(
	ctx context.Context,
	client *databricks.Client,
	fullName, workspace string,
	annos *annotations.Annotations,
) (bool, error) {
	return schemaChildIsGone(ctx, client, "table", fullName, workspace, annos,
		func(ctx context.Context, workspace, fullName string) (*v2.RateLimitDescription, error) {
			_, rateLimit, err := client.GetTable(ctx, workspace, fullName)

			return rateLimit, err
		})
}

func tableResource(
	table *databricks.Table,
	metastoreID, catalogName, schemaName string,
	parent *v2.ResourceId,
	route schemaChildRoute,
) (*v2.Resource, error) {
	fullName := strings.Join([]string{catalogName, schemaName, table.Name}, schemaNameSeparator)
	profile := schemaChildProfile(metastoreID, catalogName, schemaName, fullName, table.Owner, securableTypeTable, route)
	profile[profileKeyTableName] = table.Name
	profile[profileKeyTableType] = table.TableType

	resourceID := schemaChildResourceID(metastoreID, catalogName, schemaName, table.Name)

	// The display name is the full name rather than the leaf: main.sales.orders
	// and main.finance.orders would otherwise both read "orders" in C1.
	return rs.NewResource(
		fullName,
		tableResourceType,
		resourceID,
		rs.WithResourceProfile(profile),
		rs.WithParentResourceID(parent),
		rs.WithAnnotation(&v2.RawId{Id: resourceID}),
	)
}

// List pages the tables, views and materialized views of one schema.
func (b *tableBuilder) List(ctx context.Context, parentResourceID *v2.ResourceId, attr rs.SyncOpAttrs) ([]*v2.Resource, *rs.SyncOpResults, error) {
	return listSchemaChildren(ctx, schemaChildScope{b.client, b.clientID, b.workspaces}, tableResourceType, parentResourceID, attr,
		func(ctx context.Context, route schemaChildRoute, metastoreID, catalogName, schemaName, pageToken string) (
			[]*v2.Resource, string, *v2.RateLimitDescription, error) {
			tables, next, rateLimit, err := b.client.ListTables(ctx, route.Workspace, catalogName, schemaName, pageToken, ResourcesPageSize)
			if err != nil {
				return nil, "", rateLimit, err
			}

			var rv []*v2.Resource
			for _, table := range tables {
				if table.Name == "" {
					ctxzap.Extract(ctx).Debug("databricks-connector: skipping a table with no name",
						zap.String("schema", catalogName+schemaNameSeparator+schemaName))
					continue
				}

				built, err := tableResource(&table, metastoreID, catalogName, schemaName, parentResourceID, route)
				if err != nil {
					return nil, "", rateLimit, fmt.Errorf(
						"databricks-connector: failed to build the resource for table %s.%s.%s: %w", catalogName, schemaName, table.Name, err)
				}
				rv = append(rv, built)
			}

			return rv, next, rateLimit, nil
		})
}

// isViewLike reports a view or a metric view. Both reject the table DML set, and
// the grants API rejects adding ALL_PRIVILEGES on either.
func isViewLike(tableType string) bool {
	switch strings.ToUpper(strings.TrimSpace(tableType)) {
	case tableTypeView, tableTypeMetricView:
		return true
	default:
		return false
	}
}

// refreshIsRequestable reports the table types whose grants API accepts REFRESH. On
// every other type, including one this connector does not name, a held REFRESH is
// still reported and the grant is not offered.
func refreshIsRequestable(tableType string) bool {
	switch strings.ToUpper(strings.TrimSpace(tableType)) {
	case tableTypeMaterializedView, tableTypeStreamingTable:
		return true
	default:
		return false
	}
}

// privilegesForTableType returns the set for a known table_type. A foreign table is
// read-only. Anything else, including a type added later, gets the union, so a
// privilege already held is reported rather than dropped.
func privilegesForTableType(tableType string) []string {
	if isViewLike(tableType) {
		return viewPrivileges
	}

	switch strings.ToUpper(strings.TrimSpace(tableType)) {
	case tableTypeMaterializedView:
		return materializedViewPrivileges
	case tableTypeStreamingTable:
		return streamingTablePrivileges
	case tableTypeManaged, tableTypeExternal, tableTypeManagedShallowClone, tableTypeExternalShallowClone:
		return tablePrivileges
	case tableTypeForeign:
		return foreignTablePrivileges
	default:
		return anyTablePrivileges
	}
}

// privilegesForTable is the set this table reports. A missing table_type falls
// back to the union rather than to one variant.
func privilegesForTable(ctx context.Context, resource *v2.Resource) []string {
	variant, _ := rs.GetProfileStringValue(rs.GetProfile(resource), profileKeyTableType)
	if variant == "" {
		ctxzap.Extract(ctx).Debug("databricks-connector: table has no table_type; reporting every variant's privileges",
			zap.String("table", resource.GetId().GetResource()))

		return anyTablePrivileges
	}

	return privilegesForTableType(variant)
}

// Entitlements are per table, not static: the privilege set follows table_type,
// and a privilege the grants API refuses must not be offered as requestable.
// C1 would otherwise advertise requests that always fail.
func (b *tableBuilder) Entitlements(ctx context.Context, resource *v2.Resource, _ rs.SyncOpAttrs) ([]*v2.Entitlement, *rs.SyncOpResults, error) {
	variant, _ := rs.GetProfileStringValue(rs.GetProfile(resource), profileKeyTableType)
	grantable := ent.WithGrantableTo(userResourceType, groupResourceType, servicePrincipalResourceType)

	privileges := privilegesForTable(ctx, resource)
	rv := make([]*v2.Entitlement, 0, len(privileges)+1)
	for _, privilege := range privileges {
		options := []ent.EntitlementOption{
			ent.WithDisplayName(fmt.Sprintf("%s %s", resource.GetDisplayName(), privilege)),
			ent.WithDescription(fmt.Sprintf("%s privilege on table %s in Databricks", privilege, resource.GetDisplayName())),
		}
		// Databricks rejects adding these three, so they are reported where a
		// principal already holds them and are never requestable.
		if !tablePrivilegeIsReportOnly(privilege, variant) {
			options = append([]ent.EntitlementOption{grantable}, options...)
		}
		rv = append(rv, ent.NewPermissionEntitlement(resource, privilege, options...))
	}

	rv = append(rv, ent.NewOwnershipEntitlement(resource, ownerEntitlement,
		ent.WithDisplayName(fmt.Sprintf("%s owner", resource.GetDisplayName())),
		ent.WithDescription(fmt.Sprintf("Owns table %s in Databricks", resource.GetDisplayName())),
	))

	return rv, nil, nil
}

// Grants carries the sync session so the workspace-Admin check behind the trust
// rule is read once per workspace per sync rather than once per table.
func (b *tableBuilder) Grants(ctx context.Context, resource *v2.Resource, attr rs.SyncOpAttrs) ([]*v2.Grant, *rs.SyncOpResults, error) {
	ctx = context.WithValue(ctx, syncSessionKey{}, attr.Session)

	return b.withLevel(tableLevel(privilegesForTable(ctx, resource))).syncGrants(ctx, resource, attr, nil)
}

func (b *tableBuilder) Grant(ctx context.Context, principal *v2.Resource, entitlement *v2.Entitlement) (annotations.Annotations, error) {
	ctx = databricks.WithoutCache(ctx)
	annos := annotations.Annotations{}
	routed, err := b.entitlementOnLiveRoute(ctx, entitlement, &annos)
	if err != nil {
		if isSecurableGoneSentinel(err) {
			return annos, status.Errorf(codes.NotFound, "databricks-connector: table %s no longer exists",
				entitlement.GetResource().GetId().GetResource())
		}

		return annos, err
	}

	// The live table_type decides this, not the one the last sync wrote: a view
	// replaced by a table takes privileges the recorded variant refuses.
	resource := routed.GetResource()
	if err := refuseUngrantableTablePrivilege(resource, routed); err != nil {
		return annos, err
	}

	writeAnnos, err := b.withLevel(tableLevel(privilegesForTable(ctx, resource))).grant(ctx, principal.GetId(), routed)

	return mergeWriteAnnotations(annos, writeAnnos), err
}

// tablePrivilegeIsReportOnly is true for the privileges a table type reports
// where already held and never offers: ALL_PRIVILEGES on a view, REFRESH where
// the type does not support it, and MODIFY on a streaming table.
func tablePrivilegeIsReportOnly(privilege, variant string) bool {
	return (privilege == privilegeAllPrivileges && isViewLike(variant)) ||
		(privilege == privilegeRefresh && !refreshIsRequestable(variant)) ||
		(privilege == "MODIFY" && strings.EqualFold(strings.TrimSpace(variant), tableTypeStreamingTable))
}

// refuseUngrantableTablePrivilege rejects the privileges a table reports but
// the grants API refuses to add, before any PATCH goes out. Revoke is not held to
// this: a privilege SQL granted still has to be removable.
func refuseUngrantableTablePrivilege(resource *v2.Resource, entitlement *v2.Entitlement) error {
	privilege, err := parseEntitlementPrivilege(entitlement.GetId())
	if err != nil {
		return err
	}

	variant, _ := rs.GetProfileStringValue(rs.GetProfile(resource), profileKeyTableType)
	if !tablePrivilegeIsReportOnly(privilege, variant) {
		return nil
	}

	normalized := strings.ToUpper(strings.TrimSpace(variant))
	switch {
	case privilege == privilegeAllPrivileges && isViewLike(variant):
		return status.Errorf(codes.InvalidArgument,
			"databricks-connector: the grants API rejects ALL_PRIVILEGES on a %s; grant SELECT or MANAGE instead", normalized)
	case privilege == privilegeRefresh && !refreshIsRequestable(variant):
		return status.Errorf(codes.InvalidArgument,
			"databricks-connector: REFRESH can be granted on a materialized view or a streaming table, not on table type %q", normalized)
	case privilege == "MODIFY" && normalized == tableTypeStreamingTable:
		return status.Errorf(codes.InvalidArgument,
			"databricks-connector: MODIFY on a streaming table is reported when already held; the grants API reference does not list it as grantable")
	}

	return nil
}

func (b *tableBuilder) Revoke(ctx context.Context, revoked *v2.Grant) (annotations.Annotations, error) {
	ctx = databricks.WithoutCache(ctx)
	annos := annotations.Annotations{}
	routed, err := b.entitlementOnLiveRoute(ctx, revoked.GetEntitlement(), &annos)
	if err != nil {
		if isSecurableGoneSentinel(err) {
			annos.Update(&v2.GrantAlreadyRevoked{})

			return annos, nil
		}

		return annos, err
	}

	// A table recreated under the same name as another type lost the old grants.
	// Revoke accepts any variant's privilege and still sends the remove. A
	// privilege the new table does not hold is already revoked only if that call succeeds.
	writeAnnos, err := b.withLevel(tableLevel(anyTablePrivileges)).
		revoke(ctx, revoked.GetPrincipal().GetId(), routed)

	return mergeWriteAnnotations(annos, writeAnnos), err
}

// entitlementOnLiveRoute reads the table itself after its parents, because the
// owner decides whether the privilege list is complete and table_type decides
// which privileges the write may ask for.
func (b *tableBuilder) entitlementOnLiveRoute(
	ctx context.Context,
	entitlement *v2.Entitlement,
	annos *annotations.Annotations,
) (*v2.Entitlement, error) {
	return childEntitlementOnLiveRoute(ctx, b.client, b.clientID, b.workspaces, "table", entitlement, annos,
		func(ctx context.Context, route schemaChildRoute, metastoreID, catalogName, schemaName, name string,
			parent *v2.ResourceId, annos *annotations.Annotations,
		) (*v2.Resource, error) {
			fullName := strings.Join([]string{catalogName, schemaName, name}, schemaNameSeparator)
			table, rateLimit, err := b.client.GetTable(ctx, route.Workspace, fullName)
			noteRateLimit(annos, rateLimit)
			if err != nil {
				// liveChildRoute has just had this workspace serve the catalog and
				// answer 200 for the schema, so a parent code here is a deletion
				// between the two reads rather than a workspace that cannot route.
				if databricks.IsSecurableGone(err, errorCodeTableGone, errorCodeSchemaGone, errorCodeCatalogGone) {
					return nil, errSecurableGone
				}

				return nil, refuseUnreadable(fmt.Sprintf(
					"databricks-connector: failed to read table %s through workspace %s", fullName, route.Workspace), err)
			}

			return tableResource(table, metastoreID, catalogName, schemaName, parent, route)
		})
}
