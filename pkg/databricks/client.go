package databricks

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"go.uber.org/zap"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/uhttp"
	"google.golang.org/grpc/codes"
)

const (
	defaultHost = "cloud.databricks.com" // aws
	azureHost   = "azuredatabricks.net"
	gcpHost     = "gcp.databricks.com"

	govCloudHost     = "cloud.databricks.us"
	govCloudDoDHost  = "cloud.databricks.mil"
	azureGovHost     = "usgov.databricks.azure.us"
	azureGovFlatHost = "databricks.azure.us"
	azureChinaHost   = "databricks.azure.cn"

	accountHostPrefix    = "accounts."
	accountHostDoDPrefix = "accounts-dod."

	// Some of these are case sensitive.
	usersEndpoint             = "/api/2.0/preview/scim/v2/Users"
	groupsEndpoint            = "/api/2.0/preview/scim/v2/Groups"
	servicePrincipalsEndpoint = "/api/2.0/preview/scim/v2/ServicePrincipals"
	rolesEndpoint             = "/api/2.0/preview/accounts/access-control/assignable-roles"
	ruleSetsEndpoint          = "/api/2.0/preview/accounts/access-control/rule-sets"

	accountUsersEndpoint             = "/api/2.0/accounts/%s/scim/v2/Users"
	accountGroupsEndpoint            = "/api/2.0/accounts/%s/scim/v2/Groups"
	accountServicePrincipalsEndpoint = "/api/2.0/accounts/%s/scim/v2/ServicePrincipals"
	accountRolesEndpoint             = "/api/2.0/preview/accounts/%s/access-control/assignable-roles"
	accountRuleSetsEndpoint          = "/api/2.0/preview/accounts/%s/access-control/rule-sets"

	accountWorkspacesEndpoint                   = "/api/2.0/accounts/%s/workspaces"
	accountWorkspaceAssignmentsEndpoint         = "/api/2.0/accounts/%s/workspaces/%s/permissionassignments"
	accountWorkspacePrincipalAssignmentEndpoint = "/api/2.0/accounts/%s/workspaces/%s/permissionassignments/principals/%s"
)

type Client struct {
	httpClient        *uhttp.BaseHttpClient
	baseUrl           *url.URL
	accountBaseUrl    *url.URL
	auth              Auth
	etag              string
	accountId         string
	excludeWorkspaces map[string]struct{}

	isAccAPIAvailable bool
}

// hostMatches reports whether hostname equals suffix or sits under it at a DNS
// label boundary. Plain strings.HasSuffix would let evilazuredatabricks.net
// match azuredatabricks.net; requiring the leading dot prevents that.
func hostMatches(hostname, suffix string) bool {
	return hostname == suffix || strings.HasSuffix(hostname, "."+suffix)
}

var ErrHostNotDatabricks = errors.New("host is not a Databricks domain")

var ErrNotAccountHost = errors.New("host is not a Databricks account console host")

var ErrNoAccountZone = errors.New("hostname is under no known Databricks cloud zone")

var databricksDomains = []string{
	"databricks.com",
	"azuredatabricks.net",
	"databricks.us",
	"databricks.mil",
	"databricks.azure.us",
	"databricks.azure.cn",
}

var accountHostByZone = []struct {
	zone        string
	accountHost string
}{
	{govCloudDoDHost, accountHostDoDPrefix + govCloudDoDHost},
	{govCloudHost, accountHostPrefix + govCloudHost},
	// azureGovHost sits under azureGovFlatHost, so the longer suffix is tested first.
	{azureGovHost, accountHostPrefix + azureGovHost},
	{azureGovFlatHost, accountHostPrefix + azureGovFlatHost},
	{azureChinaHost, accountHostPrefix + azureChinaHost},
	{azureHost, accountHostPrefix + azureHost},
	{gcpHost, accountHostPrefix + gcpHost},
	{defaultHost, accountHostPrefix + defaultHost},
}

// Letters may be upper case. Anything else non-ASCII is rejected so ToLower
// cannot map U+0130 to "i" and dial a different host.
func isDNSName(host string) bool {
	if host == "" || len(host) > 253 {
		return false
	}

	for _, label := range strings.Split(host, ".") {
		if label == "" || len(label) > 63 || !isAlphaNum(label[0]) || !isAlphaNum(label[len(label)-1]) {
			return false
		}
		for i := 0; i < len(label); i++ {
			if !isAlphaNum(label[i]) && label[i] != '-' {
				return false
			}
		}
	}

	return true
}

func isAlphaNum(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

// NormalizeHost lower-cases ASCII letters and drops surrounding spaces, a
// trailing dot and the default HTTPS port. Non-ASCII is left alone: ToLower maps
// U+0130 to "i", which would turn a rejected name into a valid one.
func NormalizeHost(host string) string {
	host = strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + 'a' - 'A'
		}
		return r
	}, strings.TrimSpace(host))
	host = strings.TrimSuffix(host, ":443")

	return strings.TrimSuffix(host, ".")
}

// ValidateHostname returns hostname normalised by NormalizeHost when it is a DNS
// name under one of databricksDomains. field names the config field in the error.
func ValidateHostname(field, hostname string) (string, error) {
	host := NormalizeHost(hostname)
	if host == "" {
		return "", uhttp.WrapErrors(codes.InvalidArgument,
			fmt.Sprintf("%s is empty", field),
			fmt.Errorf("%s is empty", field))
	}

	if !isDNSName(host) {
		return "", uhttp.WrapErrors(codes.InvalidArgument,
			fmt.Sprintf("%s %q: expected a bare DNS hostname", field, hostname),
			fmt.Errorf("%s is not a bare DNS hostname", field))
	}

	for _, domain := range databricksDomains {
		if hostMatches(host, domain) {
			return host, nil
		}
	}

	return "", uhttp.WrapErrors(codes.InvalidArgument,
		fmt.Sprintf("%s %q: expected a host under one of: %s", field, hostname, strings.Join(databricksDomains, ", ")),
		ErrHostNotDatabricks)
}

// ValidateAccountHostname applies ValidateHostname and also requires the
// accounts. or accounts-dod. prefix.
func ValidateAccountHostname(accountHostname string) (string, error) {
	host, err := ValidateHostname("account-hostname", accountHostname)
	if err != nil {
		return "", err
	}

	if strings.HasPrefix(host, accountHostPrefix) || strings.HasPrefix(host, accountHostDoDPrefix) {
		return host, nil
	}

	return "", uhttp.WrapErrors(codes.InvalidArgument,
		fmt.Sprintf("account-hostname %q: expected a host starting with %q or %q, or leave it unset to derive one from hostname",
			accountHostname, accountHostPrefix, accountHostDoDPrefix),
		ErrNotAccountHost)
}

// LookupAccountHostname returns the account console host for a workspace
// suffix, and false when the suffix sits under no zone in accountHostByZone.
func LookupAccountHostname(hostname string) (string, bool) {
	host := NormalizeHost(hostname)
	for _, zone := range accountHostByZone {
		if hostMatches(host, zone.zone) {
			return zone.accountHost, true
		}
	}

	return "", false
}

// GetAccountHostname returns the account console host for a workspace suffix,
// or accounts.<hostname> for a suffix it does not map.
func GetAccountHostname(hostname string) string {
	if accountHost, ok := LookupAccountHostname(hostname); ok {
		return accountHost
	}

	return accountHostPrefix + NormalizeHost(hostname)
}

func NewClient(ctx context.Context, httpClient *http.Client, hostname, accountHostname, accountID, baseURL string, auth Auth, excludeWorkspaces []string) (*Client, error) {
	var baseUrl *url.URL
	var err error

	excludeSet := make(map[string]struct{}, len(excludeWorkspaces))
	for _, w := range excludeWorkspaces {
		w = strings.TrimSpace(w)
		if w == "" {
			continue
		}
		excludeSet[strings.ToLower(w)] = struct{}{}
	}

	// If baseURL is provided, use it directly (for testing)
	if baseURL != "" {
		baseUrl, err = url.Parse(baseURL)
		if err != nil {
			return nil, fmt.Errorf("failed to parse base URL: %w", err)
		}
	} else {
		baseUrl = &url.URL{
			Scheme: "https",
			Host:   hostname,
		}
	}

	accountBaseUrl := &url.URL{
		Scheme: "https",
		Host:   accountHostname,
	}

	// Key the cache on Cache-Control so read-before-write no-cache reads don't overwrite the shared sync entry.
	cli, err := uhttp.NewBaseHttpClientWithContext(ctx, httpClient, uhttp.WithCacheKeyHeaders("Cache-Control"))
	return &Client{
		httpClient:        cli,
		auth:              auth,
		accountId:         accountID,
		accountBaseUrl:    accountBaseUrl,
		baseUrl:           baseUrl,
		excludeWorkspaces: excludeSet,

		// OAuth is the only auth method, and Validate hard-fails when the account
		// plane is unreachable, so availability is an invariant rather than
		// something callers must wait for Validate to establish.
		isAccAPIAvailable: true,
	}, err
}

// isWorkspaceExcluded case-insensitively matches w against the exclude set (name,
// deployment name, or ID) — Databricks lowercases deployment_name but not workspace_name.
// Returns every exclude-set key that matched, since a workspace can match more than one.
func (c *Client) isWorkspaceExcluded(w Workspace) ([]string, bool) {
	if len(c.excludeWorkspaces) == 0 {
		return nil, false
	}
	var keys []string
	for _, key := range []string{w.Name, w.DeploymentName, strconv.Itoa(w.ID)} {
		key = strings.ToLower(key)
		if _, ok := c.excludeWorkspaces[key]; ok {
			keys = append(keys, key)
		}
	}
	return keys, len(keys) > 0
}

// IsWorkspaceNameExcluded reports whether deploymentName matches the
// databricks-exclude-workspaces set. Checks the name only, not via
// isWorkspaceExcluded: that also matches on ID, and a zero-value ID here would
// let an exclude entry of "0" match every workspace.
func (c *Client) IsWorkspaceNameExcluded(deploymentName string) bool {
	if len(c.excludeWorkspaces) == 0 {
		return false
	}
	_, ok := c.excludeWorkspaces[strings.ToLower(deploymentName)]
	return ok
}

func (c *Client) workspaceUrl(workspaceId string) *url.URL {
	return &url.URL{
		Scheme: "https",
		Host:   workspaceId + "." + c.baseUrl.Host,
	}
}

func (c *Client) IsAccountAPIAvailable() bool {
	return c.isAccAPIAvailable
}

func (c *Client) UpdateEtag(etag string) {
	c.etag = etag
}

func (c *Client) GetAccountId() string {
	return c.accountId
}

type ListResponse[T any] struct {
	Resources []T   `json:"Resources"`
	Total     *uint `json:"totalResults"`
}

func (c *Client) ListUsers(
	ctx context.Context,
	workspaceId string,
	vars ...Vars,
) (
	[]User,
	*uint,
	*v2.RateLimitDescription,
	error,
) {
	var u *url.URL
	if workspaceId == "" {
		u = c.accountBaseUrl.JoinPath(fmt.Sprintf(accountUsersEndpoint, c.accountId))
	} else {
		u = c.workspaceUrl(workspaceId).JoinPath(usersEndpoint)
	}

	var res ListResponse[User]
	ratelimitData, err := c.Get(ctx, u, &res, vars...)
	if err != nil {
		return nil, nil, ratelimitData, nameWorkspace403Remedy(workspaceId, err)
	}

	return res.Resources, res.Total, ratelimitData, nil
}

func (c *Client) GetUser(
	ctx context.Context,
	workspaceId string,
	userId string,
) (
	*User,
	*v2.RateLimitDescription,
	error,
) {
	var u *url.URL
	if workspaceId == "" {
		u = c.accountBaseUrl.JoinPath(fmt.Sprintf(accountUsersEndpoint, c.accountId), userId)
	} else {
		u = c.workspaceUrl(workspaceId).JoinPath(usersEndpoint, userId)
	}

	var res *User
	ratelimitData, err := c.Get(ctx, u, &res)
	if err != nil {
		return nil, ratelimitData, err
	}

	return res, ratelimitData, nil
}

func (c *Client) UpdateUser(ctx context.Context, workspaceId string, user *User) (*v2.RateLimitDescription, error) {
	var u *url.URL
	if workspaceId == "" {
		u = c.accountBaseUrl.JoinPath(fmt.Sprintf(accountUsersEndpoint, c.accountId), user.ID)
	} else {
		u = c.workspaceUrl(workspaceId).JoinPath(usersEndpoint, user.ID)
	}

	return c.Put(ctx, u, user, nil)
}

// SetUserActive sets the account-level user's active flag with a SCIM PATCH that
// targets only the active attribute, so roles, entitlements, group memberships and
// workspace assignments are untouched. The replace is idempotent: setting the state
// the user already has succeeds. A user ID that is not all digits is rejected before any
// request, since it would change the URL path.
//
// PATCH /api/2.0/accounts/{account_id}/scim/v2/Users/{id} — https://docs.databricks.com/api/scim/v1/patch-account-user
// Required permission: account admin (the OAuth service principal uses scope all-apis).
func (c *Client) SetUserActive(ctx context.Context, userID string, active bool) (*v2.RateLimitDescription, error) {
	if err := validateUserID(userID); err != nil {
		return nil, err
	}

	u := c.accountBaseUrl.JoinPath(fmt.Sprintf(accountUsersEndpoint, c.accountId), userID)
	body := PatchRequest{
		Schemas:    []string{PatchOpSchema},
		Operations: []PatchOperation{{Op: "replace", Path: "active", Value: active}},
	}

	return c.Patch(ctx, u, body, nil)
}

func (c *Client) FindUserID(
	ctx context.Context,
	workspaceId string,
	username string,
) (
	string,
	*v2.RateLimitDescription,
	error,
) {
	users, _, ratelimitData, err := c.ListUsers(
		ctx,
		workspaceId,
		&PaginationVars{Count: 1},
		NewFilterVars(fmt.Sprintf("userName eq '%s'", username)),
	)

	if err != nil {
		return "", ratelimitData, err
	}

	if len(users) == 0 {
		return "", ratelimitData, err
	}

	return users[0].ID, ratelimitData, nil
}

// GetUserByUsername returns the first user matching username, or nil; like FindUserID the filter is not escaped.
func (c *Client) GetUserByUsername(
	ctx context.Context,
	workspaceId string,
	username string,
) (
	*User,
	*v2.RateLimitDescription,
	error,
) {
	users, _, ratelimitData, err := c.ListUsers(
		ctx,
		workspaceId,
		&PaginationVars{Count: 1},
		NewFilterVars(fmt.Sprintf("userName eq '%s'", username)),
		NewUserAttrVars(),
	)
	if err != nil {
		return nil, ratelimitData, err
	}

	if len(users) == 0 {
		return nil, ratelimitData, nil
	}

	return &users[0], ratelimitData, nil
}

func (c *Client) FindUsername(
	ctx context.Context,
	workspaceId string,
	userID string,
) (
	string,
	*v2.RateLimitDescription,
	error,
) {
	users, _, ratelimitData, err := c.ListUsers(
		ctx,
		workspaceId,
		&PaginationVars{Count: 1},
		NewFilterVars(fmt.Sprintf("id eq '%s'", userID)),
	)

	if err != nil {
		return "", ratelimitData, err
	}

	if len(users) == 0 {
		return "", ratelimitData, err
	}

	return users[0].UserName, ratelimitData, nil
}

func (c *Client) ListGroups(
	ctx context.Context,
	workspaceId string,
	vars ...Vars,
) (
	[]Group,
	*uint,
	*v2.RateLimitDescription,
	error,
) {
	var u *url.URL
	if workspaceId == "" {
		u = c.accountBaseUrl.JoinPath(fmt.Sprintf(accountGroupsEndpoint, c.accountId))
	} else {
		u = c.workspaceUrl(workspaceId).JoinPath(groupsEndpoint)
	}

	var res ListResponse[Group]
	ratelimitData, err := c.Get(ctx, u, &res, vars...)
	if err != nil {
		return nil, nil, ratelimitData, nameWorkspace403Remedy(workspaceId, err)
	}

	return res.Resources, res.Total, ratelimitData, nil
}

func (c *Client) GetGroup(ctx context.Context, workspaceId, groupId string, vars ...Vars) (
	*Group,
	*v2.RateLimitDescription,
	error,
) {
	return c.getGroup(ctx, c.Get, workspaceId, groupId, vars...)
}

// GetGroupNoCache is GetGroup that bypasses the uhttp response cache. Reads that decide a
// write use it, since a cached group can be up to the cache TTL old.
//
// Vendor semantics: the SCIM single-group GET returns HTTP 404 when the group does not
// exist (deleted, or not visible from the requested plane). Callers that must distinguish
// "group vanished" from other failures use isNotFoundError on the returned error. The
// vendor's attribute projection is unreliable across read shapes: multi-group lists and
// even single-group GETs can come back with the requested attributes stripped (observed
// on the CI tenant, actions run 45719189560) — callers that need meta should use
// FindGroupByID / FindGroupByName and see those docs for which read shape actually
// carries it.
func (c *Client) GetGroupNoCache(ctx context.Context, workspaceId, groupId string, vars ...Vars) (
	*Group,
	*v2.RateLimitDescription,
	error,
) {
	return c.getGroup(ctx, c.getNoCache, workspaceId, groupId, vars...)
}

// FindGroupByID resolves a single group by id via a filtered list (filter=id eq '<id>',
// count=1) instead of a direct GET. Vendor semantics (CI tenant, runs 45715149358 /
// 45719189560 / 45720792196): the account-plane SCIM API strips an explicit
// attributes=roles,entitlements,meta projection from multi-group lists, filtered lists
// AND single-group GETs alike, but returns meta when NO attributes param is sent (the
// default projection). Callers that need meta should therefore call this WITHOUT
// attribute vars; roles/entitlements come back when the vendor includes them in the
// default projection. An empty result means the group does not exist (deleted, or not
// visible from the requested plane) — the list equivalent of the 404 a direct GET
// returns.
func (c *Client) FindGroupByID(ctx context.Context, workspaceId, groupId string, vars ...Vars) (
	[]Group,
	*uint,
	*v2.RateLimitDescription,
	error,
) {
	return c.ListGroups(
		ctx,
		workspaceId,
		append([]Vars{&PaginationVars{Count: 1}, NewFilterVars(fmt.Sprintf("id eq '%s'", groupId))}, vars...)...,
	)
}

// FindGroupByName resolves a single group by displayName via a filtered list
// (filter=displayName eq '<name>', count=1). Vendor semantics: on the CI tenant the
// id-filtered read came back projection-stripped while the displayName-filtered read
// with NO attributes param returned meta twice (actions runs 45719189560/45720792196),
// making this the only read shape proven to carry meta for account groups. Same empty
// result semantics as FindGroupByID. Mirrors FindGroupID's filter construction, with
// the value run through escapeSCIMString: single quotes stay raw (this vendor rejects
// the RFC 7644 backslash-quote escape as a bad JSON escape), the backslash is doubled
// and double quotes are escaped as \" (the vendor parses the value as a JSON string),
// so names like "Bob's team" produce a filter the vendor accepts.
func (c *Client) FindGroupByName(ctx context.Context, workspaceId, displayName string, vars ...Vars) (
	[]Group,
	*uint,
	*v2.RateLimitDescription,
	error,
) {
	escaped := escapeSCIMString(displayName)
	return c.ListGroups(
		ctx,
		workspaceId,
		append([]Vars{&PaginationVars{Count: 1}, NewFilterVars(fmt.Sprintf("displayName eq '%s'", escaped))}, vars...)...,
	)
}

// escapeSCIMString escapes a value for use inside a single-quoted Databricks SCIM
// filter string literal. Vendor semantics (CI tenant, run for 77e6e793): Databricks
// parses the comparison value as a JSON string and REJECTS RFC 7644's \' escape with
// 400 "Unrecognized character escape" for the \' pair; a raw single quote inside
// the literal is accepted (the proven-good displayName eq 'test-users' read
// carried one only by luck, but the O'Brien failure proves \' specifically is
// wrong). So the backslash
// is doubled (so a trailing "\" cannot swallow the closing quote) and a double
// quote is escaped as \" (a literal " would terminate the JSON string early and
// 400 the filter), while single quotes stay raw.
func escapeSCIMString(v string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(v)
}

func (c *Client) getGroup(
	ctx context.Context,
	get func(context.Context, *url.URL, interface{}, ...Vars) (*v2.RateLimitDescription, error),
	workspaceId, groupId string,
	vars ...Vars,
) (
	*Group,
	*v2.RateLimitDescription,
	error,
) {
	var u *url.URL
	if workspaceId == "" {
		u = c.accountBaseUrl.JoinPath(fmt.Sprintf(accountGroupsEndpoint, c.accountId), groupId)
	} else {
		u = c.workspaceUrl(workspaceId).JoinPath(groupsEndpoint, groupId)
	}

	var res *Group
	ratelimitData, err := get(ctx, u, &res, vars...)
	if err != nil {
		return nil, ratelimitData, err
	}

	return res, ratelimitData, nil
}

// PatchGroup applies SCIM PATCH operations to a group, changing only the attributes the
// operations target.
func (c *Client) PatchGroup(ctx context.Context, workspaceId, groupId string, operations ...PatchOperation) (*v2.RateLimitDescription, error) {
	var u *url.URL
	if workspaceId == "" {
		u = c.accountBaseUrl.JoinPath(fmt.Sprintf(accountGroupsEndpoint, c.accountId), groupId)
	} else {
		u = c.workspaceUrl(workspaceId).JoinPath(groupsEndpoint, groupId)
	}

	body := PatchRequest{
		Schemas:    []string{PatchOpSchema},
		Operations: operations,
	}

	return c.Patch(ctx, u, body, nil)
}

func (c *Client) FindGroupID(
	ctx context.Context,
	workspaceId string,
	displayName string,
) (
	string,
	*v2.RateLimitDescription,
	error,
) {
	groups, _, ratelimitData, err := c.ListGroups(
		ctx,
		workspaceId,
		&PaginationVars{Count: 1},
		NewFilterVars(fmt.Sprintf("displayName eq '%s'", escapeSCIMString(displayName))),
	)

	if err != nil {
		return "", ratelimitData, err
	}

	if len(groups) == 0 {
		return "", ratelimitData, err
	}

	return groups[0].ID, ratelimitData, nil
}

func (c *Client) FindGroupDisplayName(
	ctx context.Context,
	workspaceId,
	groupID string,
) (
	string,
	*v2.RateLimitDescription,
	error,
) {
	groups, _, ratelimitData, err := c.ListGroups(
		ctx,
		workspaceId,
		&PaginationVars{Count: 1},
		NewFilterVars(fmt.Sprintf("id eq '%s'", groupID)),
	)

	if err != nil {
		return "", ratelimitData, err
	}

	if len(groups) == 0 {
		return "", ratelimitData, err
	}

	return groups[0].DisplayName, ratelimitData, nil
}

func (c *Client) ListServicePrincipals(
	ctx context.Context,
	workspaceId string,
	vars ...Vars,
) (
	[]ServicePrincipal,
	*uint,
	*v2.RateLimitDescription,
	error,
) {
	var u *url.URL
	if workspaceId == "" {
		u = c.accountBaseUrl.JoinPath(fmt.Sprintf(accountServicePrincipalsEndpoint, c.accountId))
	} else {
		u = c.workspaceUrl(workspaceId).JoinPath(servicePrincipalsEndpoint)
	}

	var res ListResponse[ServicePrincipal]
	ratelimitData, err := c.Get(ctx, u, &res, vars...)
	if err != nil {
		return nil, nil, ratelimitData, nameWorkspace403Remedy(workspaceId, err)
	}

	return res.Resources, res.Total, ratelimitData, nil
}

func (c *Client) GetServicePrincipal(
	ctx context.Context,
	workspaceId string,
	servicePrincipalID string,
) (
	*ServicePrincipal,
	*v2.RateLimitDescription,
	error,
) {
	var u *url.URL
	if workspaceId == "" {
		u = c.accountBaseUrl.JoinPath(fmt.Sprintf(accountServicePrincipalsEndpoint, c.accountId), servicePrincipalID)
	} else {
		u = c.workspaceUrl(workspaceId).JoinPath(servicePrincipalsEndpoint, servicePrincipalID)
	}

	var res *ServicePrincipal
	ratelimitData, err := c.Get(ctx, u, &res)
	return res, ratelimitData, err
}

func (c *Client) UpdateServicePrincipal(
	ctx context.Context,
	workspaceId string,
	servicePrincipal *ServicePrincipal,
) (
	*v2.RateLimitDescription,
	error,
) {
	var u *url.URL
	if workspaceId == "" {
		u = c.accountBaseUrl.JoinPath(fmt.Sprintf(accountServicePrincipalsEndpoint, c.accountId), servicePrincipal.ID)
	} else {
		u = c.workspaceUrl(workspaceId).JoinPath(servicePrincipalsEndpoint, servicePrincipal.ID)
	}
	return c.Put(ctx, u, servicePrincipal, nil)
}

func (c *Client) FindServicePrincipalID(
	ctx context.Context,
	workspaceId string,
	appID string,
) (
	string,
	*v2.RateLimitDescription,
	error,
) {
	servicePrincipals, _, ratelimitData, err := c.ListServicePrincipals(
		ctx,
		workspaceId,
		&PaginationVars{Count: 1},
		NewFilterVars(fmt.Sprintf("applicationId eq '%s'", appID)),
	)

	if err != nil {
		return "", ratelimitData, err
	}

	if len(servicePrincipals) == 0 {
		return "", ratelimitData, err
	}

	return servicePrincipals[0].ID, ratelimitData, nil
}

func (c *Client) FindServicePrincipalAppID(
	ctx context.Context,
	workspaceId string,
	servicePrincipalID string,
) (
	string,
	*v2.RateLimitDescription,
	error,
) {
	servicePrincipals, _, ratelimitData, err := c.ListServicePrincipals(
		ctx,
		workspaceId,
		&PaginationVars{Count: 1},
		NewFilterVars(fmt.Sprintf("id eq '%s'", servicePrincipalID)),
	)

	if err != nil {
		return "", ratelimitData, err
	}

	if len(servicePrincipals) == 0 {
		return "", ratelimitData, err
	}

	return servicePrincipals[0].ApplicationID, ratelimitData, nil
}

func (c *Client) ListRoles(
	ctx context.Context,
	workspaceId string,
	resourceType string,
	resourceId string,
) (
	[]Role,
	*v2.RateLimitDescription,
	error,
) {
	var res struct {
		Roles []Role `json:"roles"`
	}

	var u *url.URL
	if workspaceId == "" {
		u = c.accountBaseUrl.JoinPath(fmt.Sprintf(accountRolesEndpoint, c.accountId))
	} else {
		u = c.workspaceUrl(workspaceId).JoinPath(rolesEndpoint)
	}

	resourcePayload, err := url.JoinPath("accounts", c.accountId, resourceType, resourceId)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to prepare resource payload: %w", err)
	}

	ratelimitData, err := c.Get(ctx, u, &res, NewResourceVars(resourcePayload))
	if err != nil {
		return nil, ratelimitData, nameWorkspace403Remedy(workspaceId, err)
	}

	return res.Roles, ratelimitData, nil
}

// ListWorkspaces returns the account's workspaces, minus any excluded by the
// databricks-exclude-workspaces field. GET /accounts/{id}/workspaces (unpaginated).
func (c *Client) ListWorkspaces(
	ctx context.Context,
) (
	[]Workspace,
	*v2.RateLimitDescription,
	error,
) {
	var res []Workspace

	u := c.accountBaseUrl.JoinPath(fmt.Sprintf(accountWorkspacesEndpoint, c.accountId))
	ratelimitData, err := c.Get(ctx, u, &res)
	if err != nil {
		return nil, ratelimitData, err
	}

	if len(c.excludeWorkspaces) == 0 {
		return res, ratelimitData, nil
	}

	matched := make(map[string]struct{}, len(c.excludeWorkspaces))
	filtered := make([]Workspace, 0, len(res))
	for _, w := range res {
		if keys, ok := c.isWorkspaceExcluded(w); ok {
			for _, key := range keys {
				matched[key] = struct{}{}
			}
			continue
		}
		filtered = append(filtered, w)
	}

	unmatched := make([]string, 0, len(c.excludeWorkspaces))
	for key := range c.excludeWorkspaces {
		if _, ok := matched[key]; !ok {
			unmatched = append(unmatched, key)
		}
	}
	ctxzap.Extract(ctx).Debug("databricks: applied workspace exclusions",
		zap.Int("excluded", len(res)-len(filtered)),
		zap.Strings("unmatched_exclude_entries", unmatched),
	)

	return filtered, ratelimitData, nil
}

// GetWorkspace finds a single workspace by deployment name from the account's
// workspace list (there is no single-workspace GET endpoint).
func (c *Client) GetWorkspace(
	ctx context.Context,
	deploymentName string,
) (
	*Workspace,
	*v2.RateLimitDescription,
	error,
) {
	workspaces, ratelimitData, err := c.ListWorkspaces(ctx)
	if err != nil {
		return nil, ratelimitData, err
	}

	for _, w := range workspaces {
		if w.DeploymentName == deploymentName {
			return &w, ratelimitData, nil
		}
	}

	return nil, ratelimitData, uhttp.WrapErrors(codes.NotFound, fmt.Sprintf("workspace %s not found", deploymentName))
}

func (c *Client) ListWorkspaceMembers(
	ctx context.Context,
	workspaceId string,
) (
	[]WorkspaceAssignment,
	*v2.RateLimitDescription,
	error,
) {
	return c.listWorkspaceAssignments(ctx, workspaceId, false)
}

// listWorkspaceAssignments lists the workspace's assignments; noCache skips
// the uhttp response cache.
func (c *Client) listWorkspaceAssignments(
	ctx context.Context,
	workspaceId string,
	noCache bool,
) (
	[]WorkspaceAssignment,
	*v2.RateLimitDescription,
	error,
) {
	var res struct {
		Assignments []WorkspaceAssignment `json:"permission_assignments"`
	}

	u := c.accountBaseUrl.JoinPath(fmt.Sprintf(accountWorkspaceAssignmentsEndpoint, c.accountId, workspaceId))
	get := c.Get
	if noCache {
		get = c.getNoCache
	}
	ratelimitData, err := get(ctx, u, &res)
	if err != nil {
		return nil, ratelimitData, err
	}

	return res.Assignments, ratelimitData, nil
}

// validatePrincipalID rejects non-numeric IDs: the assignments API addresses
// principals by numeric ID, and a group's composite resource ID would never match.
func validatePrincipalID(principalID string) error {
	if _, err := strconv.Atoi(principalID); err != nil {
		return uhttp.WrapErrors(
			codes.InvalidArgument,
			fmt.Sprintf("principal ID must be numeric; compound group IDs are not supported here: %q", principalID),
		)
	}

	return nil
}

// validateUserID accepts only ASCII digits, the form of a Databricks user ID. Unlike
// strconv.Atoi it rejects signs ("+42", "-1"), and the message names the user ID.
func validateUserID(userID string) error {
	if userID == "" || strings.IndexFunc(userID, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
		return uhttp.WrapErrors(
			codes.InvalidArgument,
			fmt.Sprintf("user ID must contain only digits 0-9: %q", userID),
		)
	}

	return nil
}

// workspacePrincipalAssignmentURL is the URL of a single principal's assignment
// on a workspace.
func (c *Client) workspacePrincipalAssignmentURL(workspaceId, principalId string) *url.URL {
	return c.accountBaseUrl.JoinPath(fmt.Sprintf(accountWorkspacePrincipalAssignmentEndpoint, c.accountId, workspaceId, principalId))
}

// AddWorkspaceMember grants the "USER" workspace permission to a principal.
//
// The assignments endpoint is full-replacement, not PATCH. An existing
// assignment of any kind (USER and/or ADMIN) already grants workspace access,
// so nothing is written and an existing ADMIN is never touched.
//
// GET /api/2.0/accounts/{account_id}/workspaces/{workspace_id}/permissionassignments, then
// PUT /api/2.0/accounts/{account_id}/workspaces/{workspace_id}/permissionassignments/principals/{principal_id}.
func (c *Client) AddWorkspaceMember(
	ctx context.Context,
	workspaceId string,
	principalId string,
) (bool, *v2.RateLimitDescription, error) {
	if err := validatePrincipalID(principalId); err != nil {
		return false, nil, err
	}

	hasAssignment, ratelimitData, err := c.currentWorkspacePermissions(ctx, workspaceId, principalId)
	if err != nil {
		return false, ratelimitData, fmt.Errorf("failed to read current workspace permission assignment: %w", err)
	}

	if hasAssignment {
		return true, ratelimitData, nil
	}

	payload := struct {
		Permissions []string `json:"permissions"`
	}{
		Permissions: []string{WorkspaceUserPermission},
	}

	putRatelimitData, err := c.Put(ctx, c.workspacePrincipalAssignmentURL(workspaceId, principalId), payload, nil)
	if putRatelimitData != nil {
		ratelimitData = putRatelimitData
	}

	return false, ratelimitData, err
}

// RemoveWorkspaceMember removes a principal's workspace assignment.
//
// The whole assignment (USER and/or ADMIN) is deleted because C1 models a
// single "member" grant; this matches the previous behavior of wiping the
// assignment with an empty PUT.
// https://docs.databricks.com/api/access-management/v1/delete-workspace-permission-assignment
func (c *Client) RemoveWorkspaceMember(
	ctx context.Context,
	workspaceId string,
	principalId string,
) (bool, *v2.RateLimitDescription, error) {
	if err := validatePrincipalID(principalId); err != nil {
		return false, nil, err
	}

	hasAssignment, ratelimitData, err := c.currentWorkspacePermissions(ctx, workspaceId, principalId)
	if err != nil {
		return false, ratelimitData, fmt.Errorf("failed to read current workspace permission assignment: %w", err)
	}

	if !hasAssignment {
		return true, ratelimitData, nil
	}

	deleteRatelimitData, err := c.Delete(ctx, c.workspacePrincipalAssignmentURL(workspaceId, principalId))
	if deleteRatelimitData != nil {
		ratelimitData = deleteRatelimitData
	}

	// Removed between the read and the DELETE: already revoked.
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound {
		return true, ratelimitData, nil
	}

	return false, ratelimitData, err
}

// currentWorkspacePermissions reports whether the principal holds any
// permission on the workspace. It lists every assignment and matches by
// principal ID: there's no API to fetch a single assignment directly. An entry
// for the principal carrying an error is returned as an error, so callers
// never write on top of an assignment that couldn't be read properly.
//
// GET /api/2.0/accounts/{account_id}/workspaces/{workspace_id}/permissionassignments.
func (c *Client) currentWorkspacePermissions(
	ctx context.Context,
	workspaceId string,
	principalId string,
) (
	bool,
	*v2.RateLimitDescription,
	error,
) {
	// Read-before-write: a cached list would miss earlier PUTs/DELETEs.
	assignments, ratelimitData, err := c.listWorkspaceAssignments(ctx, workspaceId, true)
	if err != nil {
		return false, ratelimitData, err
	}

	for _, assignment := range assignments {
		if assignment.Principal == nil {
			continue
		}
		if strconv.Itoa(assignment.Principal.ID) != principalId {
			continue
		}
		if assignment.Error != "" {
			return false, ratelimitData, uhttp.WrapErrors(
				codes.Internal,
				fmt.Sprintf("workspace %s assignment for principal %s has an error: %s", workspaceId, principalId, assignment.Error),
			)
		}

		return len(assignment.Permissions) > 0, ratelimitData, nil
	}

	return false, ratelimitData, nil
}

func (c *Client) ListRuleSets(
	ctx context.Context,
	workspaceId string,
	resourceType string,
	resourceId string,
) (
	[]RuleSet,
	*v2.RateLimitDescription,
	error,
) {
	var u *url.URL
	if workspaceId == "" {
		u = c.accountBaseUrl.JoinPath(fmt.Sprintf(accountRuleSetsEndpoint, c.accountId))
	} else {
		u = c.workspaceUrl(workspaceId).JoinPath(ruleSetsEndpoint)
	}

	resourcePayload, err := url.JoinPath("accounts", c.accountId, resourceType, resourceId, "ruleSets", "default")
	if err != nil {
		return nil, nil, fmt.Errorf("failed to prepare resource payload: %w", err)
	}

	var res struct {
		RuleSets []RuleSet `json:"grant_rules"`
		Etag     string    `json:"etag"`
	}
	ratelimitData, err := c.Get(ctx, u, &res, NewNameVars(resourcePayload, c.etag))
	if err != nil {
		return nil, ratelimitData, nameWorkspace403Remedy(workspaceId, err)
	}

	c.UpdateEtag(res.Etag)

	return res.RuleSets, ratelimitData, nil
}

func (c *Client) UpdateRuleSets(
	ctx context.Context,
	workspaceId, resourceType, resourceId string,
	ruleSets []RuleSet,
) (
	*v2.RateLimitDescription,
	error,
) {
	var u *url.URL
	if workspaceId == "" {
		u = c.accountBaseUrl.JoinPath(fmt.Sprintf(accountRuleSetsEndpoint, c.accountId))
	} else {
		u = c.workspaceUrl(workspaceId).JoinPath(ruleSetsEndpoint)
	}

	resourcePayload, err := url.JoinPath("accounts", c.accountId, resourceType, resourceId, "ruleSets", "default")
	if err != nil {
		return nil, fmt.Errorf("failed to prepare resource payload: %w", err)
	}

	payload := struct {
		Name    string `json:"name"`
		RuleSet struct {
			Name       string    `json:"name"`
			Etag       string    `json:"etag"`
			GrantRules []RuleSet `json:"grant_rules"`
		} `json:"rule_set"`
	}{
		Name: resourcePayload,
		RuleSet: struct {
			Name       string    `json:"name"`
			Etag       string    `json:"etag"`
			GrantRules []RuleSet `json:"grant_rules"`
		}{
			Name:       resourcePayload,
			Etag:       c.etag,
			GrantRules: ruleSets,
		},
	}

	return c.Put(ctx, u, payload, nil, NewNameVars(resourcePayload, c.etag))
}

type Name struct {
	GivenName  string `json:"givenName"`
	FamilyName string `json:"familyName"`
}

type CreateUserBody struct {
	// this is actually the email:
	//	https://docs.databricks.com/api/account/accountusers/create#userName
	UserName    string `json:"userName"`
	Name        Name   `json:"name"`
	Id          string `json:"id,omitempty"` // Not currently supported, reserved for future use.
	Active      bool   `json:"active"`
	DisplayName string `json:"displayName"`
}

type CreateUserResponse CreateUserBody

// https://docs.databricks.com/api/account/accountusers/create
func (c *Client) CreateUser(
	ctx context.Context,
	workspaceId string,
	body *CreateUserBody,
) (
	*CreateUserResponse,
	*v2.RateLimitDescription,
	error,
) {
	var u *url.URL
	if workspaceId == "" {
		u = c.accountBaseUrl.JoinPath(fmt.Sprintf(accountUsersEndpoint, c.accountId))
	} else {
		return nil, nil, fmt.Errorf("creating users is not implemented yet for workspaces")
	}

	var res CreateUserResponse
	ratelimitData, err := c.Post(ctx, u, body, &res)
	if err != nil {
		return nil, ratelimitData, err
	}
	return &res, ratelimitData, nil
}

// https://docs.databricks.com/api/account/accountusers/delete
func (c *Client) DeleteUser(
	ctx context.Context,
	workspaceId string,
	userId string,
) (
	*v2.RateLimitDescription,
	error,
) {
	var u *url.URL
	if workspaceId == "" {
		u = c.accountBaseUrl.JoinPath(fmt.Sprintf(accountUsersEndpoint+"/%s", c.accountId, userId))
	} else {
		return nil, fmt.Errorf("deleting users is not implemented yet for workspaces")
	}

	ratelimitData, err := c.Delete(ctx, u)
	if err != nil {
		return ratelimitData, err
	}
	return ratelimitData, nil
}
