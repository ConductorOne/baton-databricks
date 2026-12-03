package connector

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/conductorone/baton-databricks/pkg/databricks"
	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/pagination"
	ent "github.com/conductorone/baton-sdk/pkg/types/entitlement"
	rs "github.com/conductorone/baton-sdk/pkg/types/resource"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	testAccountId   = "acc-1"
	testWorkspaceId = "ws1"
	testHostname    = "example.cloud.databricks.com"
	testAccountHost = "accounts.cloud.databricks.com"
)

// hostRewriter sends every request to the test server.
type hostRewriter struct {
	target *url.URL
}

func (h *hostRewriter) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.URL.Scheme = h.target.Scheme
	req.URL.Host = h.target.Host
	return http.DefaultTransport.RoundTrip(req)
}

// newNotFoundRoleBuilder returns a role builder whose Databricks API answers 404 to every request.
func newNotFoundRoleBuilder(t *testing.T) *roleBuilder {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"detail":"User with id u1 not found"}`))
	}))
	t.Cleanup(srv.Close)

	target, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse server url: %v", err)
	}

	httpClient := &http.Client{Transport: &hostRewriter{target: target}}
	c, err := databricks.NewClient(context.Background(), httpClient, testHostname, testAccountHost, testAccountId, "", &databricks.NoAuth{}, nil)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return newRoleBuilder(c)
}

// newRoleBuilderWithHandler returns a role builder whose Databricks API is a test server
// driven by handler, so tests can assert on the exact requests (path, method, body) made.
func newRoleBuilderWithHandler(t *testing.T, handler http.HandlerFunc) *roleBuilder {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	target, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse server url: %v", err)
	}

	httpClient := &http.Client{Transport: &hostRewriter{target: target}}
	c, err := databricks.NewClient(context.Background(), httpClient, testHostname, testAccountHost, testAccountId, "", &databricks.NoAuth{}, nil)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	return newRoleBuilder(c)
}

// testGroupPrincipal builds a group resource whose Id.Resource is the compound
// "account/<acct>/group/<nativeID>" form produced by groupResourceId, mirroring what a
// real account-level group resource looks like as a Grant/Revoke principal.
func testGroupPrincipal(t *testing.T, nativeGroupID string) *v2.Resource {
	t.Helper()
	parent := &v2.ResourceId{ResourceType: accountResourceType.Id, Resource: testAccountId}
	compoundID := groupResourceId(context.Background(), nativeGroupID, parent)
	r, err := rs.NewGroupResource("Group "+nativeGroupID, groupResourceType, compoundID, nil,
		rs.WithParentResourceID(parent),
	)
	if err != nil {
		t.Fatalf("NewGroupResource: %v", err)
	}
	return r
}

func testUser(t *testing.T) *v2.Resource {
	t.Helper()
	r, err := rs.NewUserResource("alice@example.com", userResourceType, "u1", nil,
		rs.WithParentResourceID(&v2.ResourceId{ResourceType: accountResourceType.Id, Resource: testAccountId}),
	)
	if err != nil {
		t.Fatalf("NewUserResource: %v", err)
	}
	return r
}

func testRoleEntitlement(t *testing.T, workspaceRole bool) *v2.Entitlement {
	t.Helper()
	parent := &v2.ResourceId{ResourceType: accountResourceType.Id, Resource: testAccountId}
	role := AccountAdminRole
	if workspaceRole {
		parent = &v2.ResourceId{ResourceType: workspaceResourceType.Id, Resource: testWorkspaceId}
		role = WorkspaceAccessRole
	}
	r, err := roleResource(context.Background(), role, parent)
	if err != nil {
		t.Fatalf("roleResource: %v", err)
	}
	return ent.NewAssignmentEntitlement(r, RoleMemberEntitlement)
}

// testNumericUser returns a user principal with an all-digit id, the form PatchUser
// accepts (a Databricks user id is all digits).
func testNumericUser(t *testing.T) *v2.Resource {
	t.Helper()
	r, err := rs.NewUserResource("alice@example.com", userResourceType, "1001", nil,
		rs.WithParentResourceID(&v2.ResourceId{ResourceType: accountResourceType.Id, Resource: testAccountId}),
	)
	if err != nil {
		t.Fatalf("NewUserResource: %v", err)
	}
	return r
}

func assertNotInWorkspaceError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("got nil error, want FailedPrecondition")
	}
	if st, ok := status.FromError(err); !ok || st.Code() != codes.FailedPrecondition {
		t.Errorf("error = %v, want FailedPrecondition", err)
	}
	if !strings.Contains(err.Error(), "not assigned to workspace "+testWorkspaceId) {
		t.Errorf("error %q does not explain the missing workspace membership", err)
	}
}

func TestRoleGrantPrincipalNotInWorkspace(t *testing.T) {
	r := newNotFoundRoleBuilder(t)

	_, err := r.Grant(context.Background(), testUser(t), testRoleEntitlement(t, true))
	assertNotInWorkspaceError(t, err)
}

func TestRoleRevokePrincipalNotInWorkspace(t *testing.T) {
	r := newNotFoundRoleBuilder(t)

	_, err := r.Revoke(context.Background(), &v2.Grant{Principal: testUser(t), Entitlement: testRoleEntitlement(t, true)})
	assertNotInWorkspaceError(t, err)
}

func TestRoleGrantAccountPrincipalNotFound(t *testing.T) {
	r := newNotFoundRoleBuilder(t)

	_, err := r.Grant(context.Background(), testUser(t), testRoleEntitlement(t, false))
	if err == nil {
		t.Fatal("Grant succeeded for a principal missing from the account")
	}
	if st, ok := status.FromError(err); ok && st.Code() == codes.FailedPrecondition {
		t.Errorf("account role error = %v, want a plain lookup failure", err)
	}
	if !strings.Contains(err.Error(), "failed to get user") {
		t.Errorf("error %q lost the original lookup context", err)
	}
}

// TestRoleGrantGroupPrincipalParsesCompoundID is the regression test for CXH-2347 symptom B:
// granting a role to a group principal must parse the compound resource id down to the
// native group id before calling GetGroup/PatchGroup (the mock server here only answers
// requests for the native id "g-native"; sending the unparsed compound id 404s). It also
// asserts the outgoing PATCH adds only the granted role.
func TestRoleGrantGroupPrincipalParsesCompoundID(t *testing.T) {
	var capturedPatch *databricks.PatchRequest

	r := newRoleBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Groups/g-native":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"g-native","displayName":"Native Group","members":[{"value":"existing-member-1","display":"Existing","$ref":"Users/existing-member-1"}],"roles":[]}`))
		case req.Method == http.MethodPatch && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Groups/g-native":
			capturedPatch = &databricks.PatchRequest{}
			if err := json.NewDecoder(req.Body).Decode(capturedPatch); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	principal := testGroupPrincipal(t, "g-native")
	_, err := r.Grant(context.Background(), principal, testRoleEntitlement(t, false))
	if err != nil {
		t.Fatalf("Grant returned error (likely means the compound id reached GetGroup unparsed): %v", err)
	}

	if capturedPatch == nil {
		t.Fatal("expected a PATCH request updating the group, got none")
	}

	if len(capturedPatch.Operations) != 1 || capturedPatch.Operations[0].Op != "add" || capturedPatch.Operations[0].Path != "roles" {
		t.Fatalf("PATCH operations = %+v, want a single roles add", capturedPatch.Operations)
	}
	added, _ := capturedPatch.Operations[0].Value.([]any)
	if len(added) != 1 || added[0].(map[string]any)["value"] != AccountAdminRole {
		t.Errorf("PATCH added roles = %+v, want only %s", added, AccountAdminRole)
	}
}

// TestRoleGrantUserPrincipalStillWorks is the user-principal control (PROV-01): the
// group-principal fix in roles.go must not change behavior for user principals, which
// never carry a compound resource id. Rewritten from a PUT-body pin to a PATCH-body pin
// as part of retiring the whole-object user PUT (CXH-2568): the user write is now a
// single-op SCIM PATCH, never a full-object PUT. The user id is numeric (a Databricks user
// id is all digits), since PatchUser rejects non-numeric ids before any request.
func TestRoleGrantUserPrincipalStillWorks(t *testing.T) {
	numericUser := testNumericUser(t)
	var capturedPatch *databricks.PatchRequest

	r := newRoleBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users/1001":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"1001","userName":"alice@example.com","roles":[],"groups":[{"value":"g1","display":"Account Group"}]}`))
		case req.Method == http.MethodPatch && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users/1001":
			capturedPatch = &databricks.PatchRequest{}
			if err := json.NewDecoder(req.Body).Decode(capturedPatch); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	_, err := r.Grant(context.Background(), numericUser, testRoleEntitlement(t, false))
	if err != nil {
		t.Fatalf("Grant for user principal failed: %v", err)
	}

	if capturedPatch == nil {
		t.Fatal("expected a PATCH request updating the user, got none")
	}

	if len(capturedPatch.Schemas) != 1 || capturedPatch.Schemas[0] != databricks.PatchOpSchema {
		t.Errorf("PATCH schemas = %v, want [%s]", capturedPatch.Schemas, databricks.PatchOpSchema)
	}
	if len(capturedPatch.Operations) != 1 {
		t.Fatalf("PATCH operations = %+v, want exactly one op", capturedPatch.Operations)
	}
	op := capturedPatch.Operations[0]
	if op.Op != "add" || op.Path != "roles" {
		t.Errorf("PATCH op = %s %s, want add roles", op.Op, op.Path)
	}
	added, ok := op.Value.([]any)
	if !ok || len(added) != 1 {
		t.Errorf("PATCH added roles = %+v, want exactly one value", op.Value)
	} else if entry, ok := added[0].(map[string]any); !ok || entry["value"] != AccountAdminRole {
		t.Errorf("PATCH added roles = %+v, want only %s", op.Value, AccountAdminRole)
	}

	raw, err := json.Marshal(capturedPatch)
	if err != nil {
		t.Fatalf("marshal PATCH body: %v", err)
	}
	body := string(raw)
	for _, forbidden := range []string{`"userName"`, `"emails"`, `"displayName"`, `"active"`, `"groups"`} {
		if strings.Contains(body, forbidden) {
			t.Errorf("PATCH body carries full-object field %s: %s", forbidden, body)
		}
	}
}

// TestRoleGroupPrincipalRequestsRolesAttributes checks role Grant and Revoke to an account
// group read the group with the roles attributes and then PATCH only the role, without
// sending the group's members, displayName or other permissions back.
func TestRoleGroupPrincipalRequestsRolesAttributes(t *testing.T) {
	tests := []struct {
		name string
		// roles are the group's current roles: a grant needs a group that lacks the role, a revoke one that holds it.
		roles []map[string]any
		run   func(r *roleBuilder, principal *v2.Resource, entitlement *v2.Entitlement) error
	}{
		{
			name:  "grant",
			roles: []map[string]any{},
			run: func(r *roleBuilder, principal *v2.Resource, entitlement *v2.Entitlement) error {
				_, err := r.Grant(context.Background(), principal, entitlement)
				return err
			},
		},
		{
			name:  "revoke",
			roles: []map[string]any{{"value": AccountAdminRole}},
			run: func(r *roleBuilder, principal *v2.Resource, entitlement *v2.Entitlement) error {
				_, err := r.Revoke(context.Background(), &v2.Grant{Principal: principal, Entitlement: entitlement})
				return err
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotAttrs []string
			var capturedPatchBody []byte

			r := newRoleBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Groups/g-native":
					gotAttrs = req.URL.Query()["attributes"]
					writeSCIMGroup(t, w, req, map[string]any{
						"id":          "g-native",
						"displayName": "Native Group",
						"members":     []map[string]any{{"value": "existing-member-1"}},
						"roles":       tc.roles,
						"meta":        map[string]any{"resourceType": "Group"},
					})
				case req.Method == http.MethodPatch && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Groups/g-native":
					body, err := io.ReadAll(req.Body)
					if err != nil {
						http.Error(w, err.Error(), http.StatusInternalServerError)
						return
					}
					capturedPatchBody = body
					w.WriteHeader(http.StatusNoContent)
				default:
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte(`{"detail":"not found"}`))
				}
			})

			if err := tc.run(r, testGroupPrincipal(t, "g-native"), testRoleEntitlement(t, false)); err != nil {
				t.Fatalf("%s returned error: %v", tc.name, err)
			}

			if want := databricks.NewGroupRolesAttrVars().Attrs; !slices.Equal(gotAttrs, want) {
				t.Errorf("GetGroup attributes = %v, want %v", gotAttrs, want)
			}

			if capturedPatchBody == nil {
				t.Fatal("expected a PATCH request updating the group, got none")
			}

			var patch capturedGroupPut
			if err := json.Unmarshal(capturedPatchBody, &patch); err != nil {
				t.Fatalf("unmarshal PATCH body: %v", err)
			}
			if patch.DisplayName != "" || patch.Members != nil || patch.Roles != nil || patch.Entitlements != nil {
				t.Errorf("PATCH body carries group attributes beside its operation: %s", capturedPatchBody)
			}
		})
	}
}

// TestRoleGrantsSyncRequestsOnlyRoleAttributes guards the sync path: listing groups for role
// grants must not request members, which would download every group's member list per page.
func TestRoleGrantsSyncRequestsOnlyRoleAttributes(t *testing.T) {
	var groupListAttrs [][]string

	r := newRoleBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
			return
		}
		if req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Groups" {
			groupListAttrs = append(groupListAttrs, req.URL.Query()["attributes"])
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"Resources":[],"totalResults":0}`))
	})

	role := testRoleEntitlement(t, false).Resource
	token := ""
	for i := 0; i < 10; i++ {
		_, res, err := r.Grants(context.Background(), role, rs.SyncOpAttrs{PageToken: pagination.Token{Token: token}})
		if err != nil {
			t.Fatalf("Grants returned error: %v", err)
		}
		token = res.NextPageToken
		if token == "" {
			break
		}
	}

	want := []string{"roles", "entitlements", "meta"}
	if len(groupListAttrs) != 1 || !slices.Equal(groupListAttrs[0], want) {
		t.Errorf("group list attributes = %v, want a single request with %v", groupListAttrs, want)
	}
}

// userWriteCount counts mutating requests (PATCH/PUT/POST) seen by the handler, so the
// short-circuit tests can prove no write reached the API.
func userWriteCount(req *http.Request) int {
	switch req.Method {
	case http.MethodPatch, http.MethodPut, http.MethodPost:
		return 1
	}
	return 0
}

// TestUserGrantAlreadyHasReturnsGrantAlreadyExistsNoWrite pins the user Grant short-circuit:
// a user who already holds the role is answered with GrantAlreadyExists and zero writes.
func TestUserGrantAlreadyHasReturnsGrantAlreadyExistsNoWrite(t *testing.T) {
	writes := 0

	r := newRoleBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		writes += userWriteCount(req)
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users/u1":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"u1","userName":"alice@example.com","roles":[{"value":"account_admin"}],"groups":[{"value":"g1","display":"Account Group"}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	annos, err := r.Grant(context.Background(), testUser(t), testRoleEntitlement(t, false))
	if err != nil {
		t.Fatalf("Grant returned error: %v", err)
	}
	if !annos.Contains(&v2.GrantAlreadyExists{}) {
		t.Errorf("Grant annotations = %v, want GrantAlreadyExists", annos)
	}
	if writes != 0 {
		t.Errorf("Grant wrote to the user %d times, want no write", writes)
	}
}

// TestUserRevokeAbsentReturnsGrantAlreadyRevokedNoWrite pins the user Revoke short-circuit:
// a user who does not hold the role is answered with GrantAlreadyRevoked and zero writes,
// dodging the API's 400 on a remove against an empty attribute.
func TestUserRevokeAbsentReturnsGrantAlreadyRevokedNoWrite(t *testing.T) {
	writes := 0

	r := newRoleBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		writes += userWriteCount(req)
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users/u1":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"u1","userName":"alice@example.com","roles":[],"groups":[{"value":"g1","display":"Account Group"}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	annos, err := r.Revoke(context.Background(), &v2.Grant{Principal: testUser(t), Entitlement: testRoleEntitlement(t, false)})
	if err != nil {
		t.Fatalf("Revoke returned error: %v", err)
	}
	if !annos.Contains(&v2.GrantAlreadyRevoked{}) {
		t.Errorf("Revoke annotations = %v, want GrantAlreadyRevoked", annos)
	}
	if writes != 0 {
		t.Errorf("Revoke wrote to the user %d times, want no write", writes)
	}
}

// TestUserGrantPATCHRejected400SurfacesError pins the fail-closed case: a 400 from the user
// PATCH (e.g. the groups-managed-in-account rejection) surfaces as an error carrying the
// databricks-connector: prefix and wrapping the APIError.
func TestUserGrantPATCHRejected400SurfacesError(t *testing.T) {
	r := newRoleBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users/1001":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"1001","userName":"alice@example.com","roles":[],"groups":[{"value":"g1","display":"Account Group"}]}`))
		case req.Method == http.MethodPatch && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users/1001":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"Groups attribute cannot be updated as group g1 can only be managed in account"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	_, err := r.Grant(context.Background(), testNumericUser(t), testRoleEntitlement(t, false))
	if err == nil {
		t.Fatal("Grant succeeded on a rejected PATCH, want error")
	}
	if !strings.HasPrefix(err.Error(), "databricks-connector: ") {
		t.Errorf("error %q lost the databricks-connector: prefix", err)
	}
	var apiErr *databricks.APIError
	if !errors.As(err, &apiErr) {
		t.Errorf("error %v does not wrap the APIError", err)
	}
	if apiErr != nil && apiErr.StatusCode != http.StatusBadRequest {
		t.Errorf("wrapped APIError.StatusCode = %d, want 400", apiErr.StatusCode)
	}
}

// TestRoleRevokeUserPrincipalStillWorks is the revoke-side control for the user write path
// (plan AC1): a user who HOLDS the account role gets exactly one remove-op SCIM PATCH —
// never a whole-object PUT — and the Revoke succeeds.
func TestRoleRevokeUserPrincipalStillWorks(t *testing.T) {
	numericUser := testNumericUser(t)
	var capturedPatch *databricks.PatchRequest

	r := newRoleBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users/1001":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"1001","userName":"alice@example.com","roles":[{"value":"account_admin"}],"groups":[{"value":"g1","display":"Account Group"}]}`))
		case req.Method == http.MethodPatch && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users/1001":
			capturedPatch = &databricks.PatchRequest{}
			if err := json.NewDecoder(req.Body).Decode(capturedPatch); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	_, err := r.Revoke(context.Background(), &v2.Grant{Principal: numericUser, Entitlement: testRoleEntitlement(t, false)})
	if err != nil {
		t.Fatalf("Revoke for a user holding the role failed: %v", err)
	}

	if capturedPatch == nil {
		t.Fatal("expected a PATCH request updating the user, got none")
	}
	if len(capturedPatch.Schemas) != 1 || capturedPatch.Schemas[0] != databricks.PatchOpSchema {
		t.Errorf("PATCH schemas = %v, want [%s]", capturedPatch.Schemas, databricks.PatchOpSchema)
	}
	if len(capturedPatch.Operations) != 1 {
		t.Fatalf("PATCH operations = %+v, want exactly one op", capturedPatch.Operations)
	}
	op := capturedPatch.Operations[0]
	if op.Op != "remove" || op.Path != `roles[value eq "`+AccountAdminRole+`"]` {
		t.Errorf("PATCH op = %s %s, want remove roles[value eq %q]", op.Op, op.Path, AccountAdminRole)
	}
	if op.Value != nil {
		t.Errorf("remove op must not carry a value, got %v", op.Value)
	}

	raw, err := json.Marshal(capturedPatch)
	if err != nil {
		t.Fatalf("marshal PATCH body: %v", err)
	}
	body := string(raw)
	for _, forbidden := range []string{`"userName"`, `"emails"`, `"displayName"`, `"active"`, `"groups"`} {
		if strings.Contains(body, forbidden) {
			t.Errorf("PATCH body carries full-object field %s: %s", forbidden, body)
		}
	}
}

// TestRoleGrantUserWorkspaceEntitlementStillWorks covers the workspace half of the user write
// path (plan AC1): granting a workspace entitlement PATCHes a single add op on the
// entitlements attribute over the workspace-plane URL.
func TestRoleGrantUserWorkspaceEntitlementStillWorks(t *testing.T) {
	numericUser := testNumericUser(t)
	var capturedPatch *databricks.PatchRequest

	r := newRoleBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/preview/scim/v2/Users/1001":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"1001","userName":"alice@example.com","entitlements":[],"groups":[{"value":"g1","display":"Account Group"}]}`))
		case req.Method == http.MethodPatch && req.URL.Path == "/api/2.0/preview/scim/v2/Users/1001":
			capturedPatch = &databricks.PatchRequest{}
			if err := json.NewDecoder(req.Body).Decode(capturedPatch); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	_, err := r.Grant(context.Background(), numericUser, testRoleEntitlement(t, true))
	if err != nil {
		t.Fatalf("Grant of a workspace entitlement failed: %v", err)
	}

	if capturedPatch == nil {
		t.Fatal("expected a PATCH request updating the user, got none")
	}
	if len(capturedPatch.Operations) != 1 {
		t.Fatalf("PATCH operations = %+v, want exactly one op", capturedPatch.Operations)
	}
	op := capturedPatch.Operations[0]
	if op.Op != "add" || op.Path != "entitlements" {
		t.Errorf("PATCH op = %s %s, want add entitlements", op.Op, op.Path)
	}
	added, ok := op.Value.([]any)
	if !ok || len(added) != 1 {
		t.Errorf("PATCH added entitlements = %+v, want exactly one value", op.Value)
	} else if entry, ok := added[0].(map[string]any); !ok || entry["value"] != WorkspaceAccessRole {
		t.Errorf("PATCH added entitlements = %+v, want only %s", op.Value, WorkspaceAccessRole)
	}
}

// TestRoleRevokeUserWorkspaceEntitlementStillWorks covers the workspace half of the user
// revoke path (plan AC1): revoking a held workspace entitlement PATCHes a single remove op
// with the filter path form on the entitlements attribute.
func TestRoleRevokeUserWorkspaceEntitlementStillWorks(t *testing.T) {
	numericUser := testNumericUser(t)
	var capturedPatch *databricks.PatchRequest

	r := newRoleBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/preview/scim/v2/Users/1001":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"1001","userName":"alice@example.com","entitlements":[{"value":"` + WorkspaceAccessRole + `"}],"groups":[{"value":"g1","display":"Account Group"}]}`))
		case req.Method == http.MethodPatch && req.URL.Path == "/api/2.0/preview/scim/v2/Users/1001":
			capturedPatch = &databricks.PatchRequest{}
			if err := json.NewDecoder(req.Body).Decode(capturedPatch); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	_, err := r.Revoke(context.Background(), &v2.Grant{Principal: numericUser, Entitlement: testRoleEntitlement(t, true)})
	if err != nil {
		t.Fatalf("Revoke of a held workspace entitlement failed: %v", err)
	}

	if capturedPatch == nil {
		t.Fatal("expected a PATCH request updating the user, got none")
	}
	if len(capturedPatch.Operations) != 1 {
		t.Fatalf("PATCH operations = %+v, want exactly one op", capturedPatch.Operations)
	}
	op := capturedPatch.Operations[0]
	if op.Op != "remove" || op.Path != `entitlements[value eq "`+WorkspaceAccessRole+`"]` {
		t.Errorf("PATCH op = %s %s, want remove entitlements[value eq %q]", op.Op, op.Path, WorkspaceAccessRole)
	}
}

// TestUserGrantNoGroupsUserStillSingleOpPatch is the AC3 control: a user WITHOUT account-group
// membership flows through the same single-op PATCH (the narrowing never broadens), and the
// GET fixture carries no groups key at all.
func TestUserGrantNoGroupsUserStillSingleOpPatch(t *testing.T) {
	numericUser := testNumericUser(t)
	var capturedPatch *databricks.PatchRequest

	r := newRoleBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users/1001":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"1001","userName":"alice@example.com","roles":[]}`))
		case req.Method == http.MethodPatch && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users/1001":
			capturedPatch = &databricks.PatchRequest{}
			if err := json.NewDecoder(req.Body).Decode(capturedPatch); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	_, err := r.Grant(context.Background(), numericUser, testRoleEntitlement(t, false))
	if err != nil {
		t.Fatalf("Grant for a no-groups user failed: %v", err)
	}

	if capturedPatch == nil {
		t.Fatal("expected a PATCH request updating the user, got none")
	}
	if len(capturedPatch.Operations) != 1 {
		t.Fatalf("PATCH operations = %+v, want exactly one op", capturedPatch.Operations)
	}
	op := capturedPatch.Operations[0]
	if op.Op != "add" || op.Path != "roles" {
		t.Errorf("PATCH op = %s %s, want add roles", op.Op, op.Path)
	}
	raw, err := json.Marshal(capturedPatch)
	if err != nil {
		t.Fatalf("marshal PATCH body: %v", err)
	}
	body := string(raw)
	for _, forbidden := range []string{`"userName"`, `"emails"`, `"displayName"`, `"active"`, `"groups"`} {
		if strings.Contains(body, forbidden) {
			t.Errorf("PATCH body carries full-object field %s: %s", forbidden, body)
		}
	}
}

// TestUserRevokeNoGroupsUserStillSingleOpPatch is the revoke half of the AC3 no-groups
// control: a user WITHOUT account-group membership who HOLDS the role still gets exactly one
// remove-op PATCH.
func TestUserRevokeNoGroupsUserStillSingleOpPatch(t *testing.T) {
	numericUser := testNumericUser(t)
	var capturedPatch *databricks.PatchRequest

	r := newRoleBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users/1001":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"1001","userName":"alice@example.com","roles":[{"value":"account_admin"}]}`))
		case req.Method == http.MethodPatch && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users/1001":
			capturedPatch = &databricks.PatchRequest{}
			if err := json.NewDecoder(req.Body).Decode(capturedPatch); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	_, err := r.Revoke(context.Background(), &v2.Grant{Principal: numericUser, Entitlement: testRoleEntitlement(t, false)})
	if err != nil {
		t.Fatalf("Revoke for a no-groups user failed: %v", err)
	}

	if capturedPatch == nil {
		t.Fatal("expected a PATCH request updating the user, got none")
	}
	if len(capturedPatch.Operations) != 1 {
		t.Fatalf("PATCH operations = %+v, want exactly one op", capturedPatch.Operations)
	}
	op := capturedPatch.Operations[0]
	if op.Op != "remove" || op.Path != `roles[value eq "`+AccountAdminRole+`"]` {
		t.Errorf("PATCH op = %s %s, want remove roles[value eq %q]", op.Op, op.Path, AccountAdminRole)
	}
}

// TestUserGrantThenRevokeWithinCacheTTLRevokesForReal pins the cache-bypassed short-circuit
// read: a grant followed by a revoke inside the uhttp cache TTL must revoke for real. The
// revoke's short-circuit GET serves the post-grant user; a cached read would never reach the
// wire and would misreport GrantAlreadyRevoked while the role stays.
func TestUserGrantThenRevokeWithinCacheTTLRevokesForReal(t *testing.T) {
	numericUser := testNumericUser(t)
	userGets := 0
	var revokePatch *databricks.PatchRequest

	r := newRoleBuilderWithHandler(t, func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users/1001":
			userGets++
			roles := "[]"
			if userGets > 1 {
				roles = `[{"value":"` + AccountAdminRole + `"}]`
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"1001","userName":"alice@example.com","roles":` + roles + `,"groups":[{"value":"g1","display":"Account Group"}]}`))
		case req.Method == http.MethodPatch && req.URL.Path == "/api/2.0/accounts/acc-1/scim/v2/Users/1001":
			p := &databricks.PatchRequest{}
			if err := json.NewDecoder(req.Body).Decode(p); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if len(p.Operations) == 1 && p.Operations[0].Op == "remove" {
				revokePatch = p
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	})

	if _, err := r.Grant(context.Background(), numericUser, testRoleEntitlement(t, false)); err != nil {
		t.Fatalf("Grant failed: %v", err)
	}

	annos, err := r.Revoke(context.Background(), &v2.Grant{Principal: numericUser, Entitlement: testRoleEntitlement(t, false)})
	if err != nil {
		t.Fatalf("Revoke failed: %v", err)
	}
	if annos.Contains(&v2.GrantAlreadyRevoked{}) {
		t.Error("Revoke misreported GrantAlreadyRevoked off a stale cached user read")
	}
	if userGets != 2 {
		t.Errorf("user GETs = %d, want 2 (the revoke's short-circuit read must bypass the cache and reach the wire)", userGets)
	}
	if revokePatch == nil {
		t.Fatal("expected a remove-roles PATCH for the revoke, got none — the role would stay")
	}
}
