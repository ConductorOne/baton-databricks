package connector

import (
	"strconv"

	"github.com/conductorone/baton-databricks/pkg/databricks"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type syncSessionKey struct{}

func catalogRoutesKey(metastoreID string) string {
	return "unity-catalog/routes/" + metastoreID
}

func catalogRoutesForWorkspaces(workspaces []databricks.Workspace, owner string) []catalogRoute {
	routes := make([]catalogRoute, 0, len(workspaces))
	for _, workspace := range workspaces {
		routes = append(routes, catalogRoute{
			Workspace:      workspace.DeploymentName,
			WorkspaceID:    strconv.Itoa(workspace.ID),
			WorkspaceName:  workspace.Name,
			MetastoreOwner: owner,
		})
	}
	return routes
}

// workspacesFromRoutes is the route list as the workspace walkers take it. The
// syncers below the catalog all read the same routes, so the conversion lives
// here rather than once per builder.
func workspacesFromRoutes(routes []catalogRoute) ([]databricks.Workspace, error) {
	workspaces := make([]databricks.Workspace, 0, len(routes))
	for _, route := range routes {
		id, err := strconv.Atoi(route.WorkspaceID)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "databricks-connector: catalog route names an invalid workspace id %q", route.WorkspaceID)
		}
		workspaces = append(workspaces, databricks.Workspace{ID: id, DeploymentName: route.Workspace, Name: route.WorkspaceName})
	}

	return workspaces, nil
}
