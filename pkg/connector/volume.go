package connector

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/conductorone/baton-databricks/pkg/databricks"
	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	"github.com/conductorone/baton-sdk/pkg/connectorbuilder"
	ent "github.com/conductorone/baton-sdk/pkg/types/entitlement"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ connectorbuilder.StaticEntitlementSyncerV2 = (*volumeBuilder)(nil)

const (
	securableTypeVolume = "VOLUME"

	// errorCodeGenericGone is Databricks' generic 404 code, which a missing
	// volume and a workspace that cannot serve one both answer with.
	errorCodeGenericGone = "RESOURCE_DOES_NOT_EXIST"

	profileKeyVolumeName = "volume_name"
	profileKeyVolumeType = "volume_type"

	volumeWriteRemedy = "the connector must own the metastore, the parent catalog, the parent schema or the volume, " +
		"or hold MANAGE on the volume, the parent schema or the parent catalog"

	volumeTrustRemedy = "the connector's service principal must own the metastore, the parent catalog, the parent schema or the volume, " +
		"hold MANAGE on the volume, the parent schema or the parent catalog, or be assigned Admin directly on the workspace whose " +
		"admins group owns the parent catalog"
)

// volumePrivileges is the set a volume takes: its files are read and written
// rather than queried, so none of the table DML applies.
// https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges/privileges
var volumePrivileges = []string{
	privilegeAllPrivileges,
	"APPLY_TAG",
	privilegeManage,
	"READ_METADATA",
	"READ_VOLUME",
	"WRITE_VOLUME",
}

var volumeLevel = securableLevel{
	securableType:   databricks.SecurableVolume,
	noun:            "volume",
	privileges:      volumePrivileges,
	writeRemedy:     volumeWriteRemedy,
	trustRemedy:     volumeTrustRemedy,
	permissionsName: volumePermissionsName,
	trusts:          volumeGrantsAreTrustworthy,
	// No code names a missing volume: Databricks never returns
	// VOLUME_DOES_NOT_EXIST, and the generic code and both parent codes all come
	// back from a workspace that cannot serve the catalog too. None of them is
	// proof on its own, so every one is confirmed before it is believed.
	ambiguousGoneCodes: []string{errorCodeGenericGone, errorCodeSchemaGone, errorCodeCatalogGone},
	confirmGone:        volumeIsGone,
}

// volumeIsGone confirms the parent schema through the same workspace and then
// reads the volume itself. The volume endpoint answers 200 while the volume
// exists, so a 404 from a workspace that has just served the parent is the
// volume being gone rather than one it cannot reach.
func volumeIsGone(
	ctx context.Context,
	client *databricks.Client,
	fullName, workspace string,
	annos *annotations.Annotations,
) (bool, error) {
	return schemaChildIsGone(ctx, client, "volume", fullName, workspace, annos,
		func(ctx context.Context, workspace, fullName string) (*v2.RateLimitDescription, error) {
			_, rateLimit, err := client.GetVolume(ctx, workspace, fullName)

			return rateLimit, err
		})
}

type volumeBuilder struct {
	securableOps
	workspaces map[string]struct{}
}

func newVolumeBuilder(client *databricks.Client, clientID string, workspaces map[string]struct{}, sync syncPrincipals) *volumeBuilder {
	return &volumeBuilder{
		securableOps: securableOps{client: client, clientID: clientID, sync: sync, level: volumeLevel},
		workspaces:   workspaces,
	}
}

func (b *volumeBuilder) ResourceType(_ context.Context) *v2.ResourceType {
	return volumeResourceType
}

// volumePermissionsName: the permissions endpoint addresses a volume by its
// dotted full name. The metastore is carried by the host.
func volumePermissionsName(resourceID string) (string, error) {
	_, catalogName, schemaName, name, err := parseSchemaChildID(resourceID, "volume")
	if err != nil {
		return "", err
	}

	return strings.Join([]string{catalogName, schemaName, name}, schemaNameSeparator), nil
}

func volumeGrantsAreTrustworthy(
	ctx context.Context,
	client *databricks.Client,
	trust securableTrust,
	annos *annotations.Annotations,
) (bool, error) {
	return schemaChildGrantsAreTrustworthy(ctx, client, trust, databricks.SecurableVolume, annos)
}

func volumeResource(
	volume *databricks.Volume,
	metastoreID, catalogName, schemaName string,
	parent *v2.ResourceId,
	route schemaChildRoute,
) (*v2.Resource, error) {
	fullName := strings.Join([]string{catalogName, schemaName, volume.Name}, schemaNameSeparator)
	profile := schemaChildProfile(metastoreID, catalogName, schemaName, fullName, volume.Owner, securableTypeVolume, route)
	profile[profileKeyVolumeName] = volume.Name
	profile[profileKeyVolumeType] = volume.VolumeType

	resourceID := schemaChildResourceID(metastoreID, catalogName, schemaName, volume.Name)

	// The display name is the full name rather than the leaf: main.sales.files
	// and main.finance.files would otherwise both read "files" in C1.
	return rs.NewResource(
		fullName,
		volumeResourceType,
		resourceID,
		rs.WithResourceProfile(profile),
		rs.WithParentResourceID(parent),
		rs.WithAnnotation(&v2.RawId{Id: resourceID}),
	)
}

// List pages the volumes of one schema.
func (b *volumeBuilder) List(ctx context.Context, parentResourceID *v2.ResourceId, attr rs.SyncOpAttrs) ([]*v2.Resource, *rs.SyncOpResults, error) {
	return listSchemaChildren(ctx, b.client, b.clientID, b.workspaces, volumeResourceType, "volume", parentResourceID, attr,
		func(ctx context.Context, route schemaChildRoute, metastoreID, catalogName, schemaName, pageToken string) (
			[]*v2.Resource, string, *v2.RateLimitDescription, error) {
			volumes, next, rateLimit, err := b.client.ListVolumes(ctx, route.Workspace, catalogName, schemaName, pageToken, ResourcesPageSize)
			if err != nil {
				return nil, "", rateLimit, err
			}

			var rv []*v2.Resource
			for _, volume := range volumes {
				if volume.Name == "" {
					continue
				}

				built, err := volumeResource(&volume, metastoreID, catalogName, schemaName, parentResourceID, route)
				if err != nil {
					return nil, "", rateLimit, fmt.Errorf(
						"databricks-connector: failed to build the resource for volume %s.%s.%s: %w", catalogName, schemaName, volume.Name, err)
				}
				rv = append(rv, built)
			}

			return rv, next, rateLimit, nil
		})
}

func (b *volumeBuilder) StaticEntitlements(_ context.Context, _ rs.SyncOpAttrs) ([]*v2.Entitlement, *rs.SyncOpResults, error) {
	grantable := ent.WithGrantableTo(userResourceType, groupResourceType, servicePrincipalResourceType)
	rv := make([]*v2.Entitlement, 0, len(volumePrivileges)+1)
	for _, privilege := range volumePrivileges {
		rv = append(rv, ent.NewPermissionEntitlement(nil, privilege,
			grantable,
			ent.WithDescription(fmt.Sprintf("%s privilege on a volume in Databricks", privilege)),
		))
	}

	rv = append(rv, ent.NewOwnershipEntitlement(nil, ownerEntitlement,
		ent.WithDescription("Owns a volume in Databricks"),
	))

	return rv, nil, nil
}

func (b *volumeBuilder) Entitlements(context.Context, *v2.Resource, rs.SyncOpAttrs) ([]*v2.Entitlement, *rs.SyncOpResults, error) {
	return nil, nil, nil
}

// Grants carries the sync session so the workspace-Admin check behind the trust
// rule is read once per workspace per sync rather than once per volume.
func (b *volumeBuilder) Grants(ctx context.Context, resource *v2.Resource, attr rs.SyncOpAttrs) ([]*v2.Grant, *rs.SyncOpResults, error) {
	ctx = context.WithValue(ctx, syncSessionKey{}, attr.Session)

	return b.syncGrants(ctx, resource, attr, nil)
}

func (b *volumeBuilder) Grant(ctx context.Context, principal *v2.Resource, entitlement *v2.Entitlement) (annotations.Annotations, error) {
	ctx = databricks.WithoutCache(ctx)
	annos := annotations.Annotations{}
	routed, err := b.entitlementOnLiveRoute(ctx, entitlement, &annos)
	if err != nil {
		if isSecurableGoneSentinel(err) || errors.Is(err, errSecurableGone) {
			return annos, status.Errorf(codes.NotFound, "databricks-connector: volume %s no longer exists",
				entitlement.GetResource().GetId().GetResource())
		}

		return annos, err
	}

	writeAnnos, err := b.grant(ctx, principal.GetId(), routed)

	return mergeWriteAnnotations(annos, writeAnnos), err
}

func (b *volumeBuilder) Revoke(ctx context.Context, revoked *v2.Grant) (annotations.Annotations, error) {
	ctx = databricks.WithoutCache(ctx)
	annos := annotations.Annotations{}
	routed, err := b.entitlementOnLiveRoute(ctx, revoked.GetEntitlement(), &annos)
	if err != nil {
		if isSecurableGoneSentinel(err) || errors.Is(err, errSecurableGone) {
			annos.Update(&v2.GrantAlreadyRevoked{})

			return annos, nil
		}

		return annos, err
	}

	writeAnnos, err := b.revoke(ctx, revoked.GetPrincipal().GetId(), routed)

	return mergeWriteAnnotations(annos, writeAnnos), err
}

// entitlementOnLiveRoute reads the volume itself after its parents, because its
// owner is one of the four the trust check short-circuits on. liveChildRoute has
// just had this workspace serve the catalog and answer 200 for the schema, so a
// 404 here — generic or naming a parent — is the volume being gone rather than a
// workspace that cannot route to it.
func (b *volumeBuilder) entitlementOnLiveRoute(
	ctx context.Context,
	entitlement *v2.Entitlement,
	annos *annotations.Annotations,
) (*v2.Entitlement, error) {
	return childEntitlementOnLiveRoute(ctx, b.client, b.clientID, b.workspaces, "volume", entitlement, annos,
		func(ctx context.Context, route schemaChildRoute, metastoreID, catalogName, schemaName, name string,
			parent *v2.ResourceId, annos *annotations.Annotations,
		) (*v2.Resource, error) {
			fullName := strings.Join([]string{catalogName, schemaName, name}, schemaNameSeparator)
			volume, rateLimit, err := b.client.GetVolume(ctx, route.Workspace, fullName)
			noteRateLimit(annos, rateLimit)
			if err != nil {
				if databricks.IsSecurableGone(err, errorCodeGenericGone, errorCodeSchemaGone, errorCodeCatalogGone) {
					return nil, errSecurableGone
				}

				return nil, refuseUnreadable(fmt.Sprintf(
					"databricks-connector: failed to read volume %s through workspace %s", fullName, route.Workspace), err)
			}

			return volumeResource(volume, metastoreID, catalogName, schemaName, parent, route)
		})
}
