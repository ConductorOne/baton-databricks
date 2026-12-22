package connector

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/conductorone/baton-databricks/pkg/config"
	"github.com/conductorone/baton-databricks/pkg/databricks"
	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/annotations"
	"github.com/conductorone/baton-sdk/pkg/cli"
	"github.com/conductorone/baton-sdk/pkg/connectorbuilder"
	"github.com/conductorone/baton-sdk/pkg/field"
	"github.com/conductorone/baton-sdk/pkg/uhttp"
	"github.com/grpc-ecosystem/go-grpc-middleware/logging/zap/ctxzap"
	"go.uber.org/zap"
	"golang.org/x/oauth2"
	"google.golang.org/grpc/codes"
)

type Databricks struct {
	client     *databricks.Client
	workspaces []string
	// sqlWarehouseID enables incremental sync when non-empty.
	sqlWarehouseID string
}

// ResourceSyncers returns a ResourceSyncerV2 for each resource type that should be synced from the upstream service.
func (d *Databricks) ResourceSyncers(_ context.Context) []connectorbuilder.ResourceSyncerV2 {
	syncers := []connectorbuilder.ResourceSyncerV2{
		newAccountBuilder(d.client),
		newGroupBuilder(d.client),
		newServicePrincipalBuilder(d.client),
		newUserBuilder(d.client),
		newWorkspaceBuilder(d.client, d.workspaces),
		newRoleBuilder(d.client),
	}

	return syncers
}

// EventFeeds registers the audit-log event feed unconditionally; whether sql-warehouse-id
// is set gates its behavior inside ListEvents instead.
func (d *Databricks) EventFeeds(_ context.Context) []connectorbuilder.EventFeed {
	return []connectorbuilder.EventFeed{
		newAuditEventFeed(d.client, d.workspaces, d.sqlWarehouseID),
	}
}

// Asset takes an input AssetRef and attempts to fetch it using the connector's authenticated http client
// It streams a response, always starting with a metadata object, following by chunked payloads for the asset.
func (d *Databricks) Asset(_ context.Context, _ *v2.AssetRef) (string, io.ReadCloser, error) {
	return "", nil, nil
}

// Metadata returns metadata about the connector.
func (d *Databricks) Metadata(_ context.Context) (*v2.ConnectorMetadata, error) {
	return &v2.ConnectorMetadata{
		DisplayName: "Databricks",
		Description: "Connector syncing Databricks workspaces, users, groups, service principals and roles to Baton",
		AccountCreationSchema: &v2.ConnectorAccountCreationSchema{
			FieldMap: map[string]*v2.ConnectorAccountCreationSchema_Field{
				"email": {
					DisplayName: "Email",
					Required:    true,
					Description: "The email address of the user.",
					Field: &v2.ConnectorAccountCreationSchema_Field_StringField{
						StringField: &v2.ConnectorAccountCreationSchema_StringField{},
					},
					Placeholder: "Email",
					Order:       1,
				},
				"displayName": {
					DisplayName: "Display Name",
					Required:    true,
					Description: "User's display name",
					Field: &v2.ConnectorAccountCreationSchema_Field_StringField{
						StringField: &v2.ConnectorAccountCreationSchema_StringField{},
					},
					Placeholder: "Display Name",
					Order:       2,
				},
				"givenName": {
					DisplayName: "Given Name",
					Required:    false,
					Description: "User's given name",
					Field: &v2.ConnectorAccountCreationSchema_Field_StringField{
						StringField: &v2.ConnectorAccountCreationSchema_StringField{},
					},
					Placeholder: "Given Name",
					Order:       3,
				},
				"familyName": {
					DisplayName: "Family Name",
					Required:    false,
					Description: "User's family name",
					Field: &v2.ConnectorAccountCreationSchema_Field_StringField{
						StringField: &v2.ConnectorAccountCreationSchema_StringField{},
					},
					Placeholder: "Family Name",
					Order:       4,
				},
				"active": {
					DisplayName: "Active",
					Required:    false,
					Description: "if the user is active",
					Field: &v2.ConnectorAccountCreationSchema_Field_BoolField{
						BoolField: &v2.ConnectorAccountCreationSchema_BoolField{},
					},
					Placeholder: "active",
					Order:       5,
				},
			},
		},
	}, nil
}

// Validate is called to ensure that the connector is properly configured. It exercises the
// OAuth credentials against the Account API.
func (d *Databricks) Validate(ctx context.Context) (annotations.Annotations, error) {
	// A failed account API check is a fixable misconfiguration, so fail instead of
	// silently dropping account-level data.
	if _, _, err := d.client.ListRoles(ctx, "", "", ""); err != nil {
		return nil, fmt.Errorf("databricks-connector: account API validation failed: %w", err)
	}

	// Workspace enumeration is the other account-plane call every sync depends on.
	// Per-workspace probing is deliberately not done here: a workspace the service
	// principal can't reach is skipped during sync rather than failing validation.
	annos := annotations.Annotations{}
	_, rateLimit, err := d.client.ListWorkspaces(ctx)
	if rateLimit != nil {
		annos.WithRateLimiting(rateLimit)
	}
	if err != nil {
		return annos, fmt.Errorf("databricks-connector: failed to list workspaces: %w", err)
	}

	l := ctxzap.Extract(ctx)
	if d.sqlWarehouseID == "" {
		l.Info("databricks-connector: incremental sync disabled (sql-warehouse-id not set)")
		return annos, nil
	}

	l.Info("databricks-connector: incremental sync enabled", zap.String("sql_warehouse_id", d.sqlWarehouseID))
	return annos, nil
}

// New returns a new instance of the connector.
func New(
	ctx context.Context,
	hostname,
	accountHostname,
	accountID,
	baseURL string,
	auth databricks.Auth,
	excludeWorkspaces []string,
	workspaces []string,
	sqlWarehouseID string,
) (*Databricks, error) {
	httpClient, err := auth.GetClient(ctx)
	if err != nil {
		return nil, err
	}

	client, err := databricks.NewClient(ctx, httpClient, hostname, accountHostname, accountID, baseURL, auth, excludeWorkspaces)
	if err != nil {
		return nil, err
	}

	return &Databricks{
		client:     client,
		workspaces: workspaces,
		// Trimmed so a whitespace-only value counts as unset (incremental sync off).
		sqlWarehouseID: strings.TrimSpace(sqlWarehouseID),
	}, nil
}

const envAllowAnyHost = "BATON_DATABRICKS_ALLOW_ANY_HOST"

// allowAnyHost is the one parser behind both host checks, so they cannot drift
// apart. ParseBool decides: an operator who exports 0 or false means off, and a
// bare non-empty test would read either as on.
func allowAnyHost() bool {
	allow, err := strconv.ParseBool(os.Getenv(envAllowAnyHost))
	return err == nil && allow
}

// NewConnector returns a new connector builder from a configuration struct.
func NewConnector(ctx context.Context, cfg *config.Databricks, opts *cli.ConnectorOpts) (connectorbuilder.ConnectorBuilderV2, []connectorbuilder.Opt, error) {
	// The auth method decides which fields are required. Validating without it
	// would check the default group against a configuration built for another.
	authMethod := ""
	var tokenSource oauth2.TokenSource
	if opts != nil {
		authMethod = opts.SelectedAuthMethod
		tokenSource = opts.TokenSource
	}
	if err := field.Validate(config.Config, cfg, field.WithAuthMethod(authMethod)); err != nil {
		return nil, nil, err
	}

	hostname, accountHostname, err := resolveHosts(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("databricks-connector: %w", err)
	}
	if err := validateBaseURL(cfg.BaseUrl); err != nil {
		return nil, nil, fmt.Errorf("databricks-connector: %w", err)
	}
	// Without the runtime's token source there is no JWT to exchange, and falling
	// through to the client secret would fail later with a misleading error.
	if authMethod == config.WorkloadIdentityC1AuthMethod && tokenSource == nil {
		return nil, nil, fmt.Errorf("databricks-connector: auth method %q requires a ConductorOne-hosted runtime", authMethod)
	}
	auth := prepareClientAuth(cfg, authMethod, tokenSource, accountHostname)

	cb, err := New(
		ctx,
		hostname,
		accountHostname,
		cfg.AccountId,
		cfg.BaseUrl,
		auth,
		cfg.DatabricksExcludeWorkspaces,
		cfg.Workspaces,
		cfg.SqlWarehouseId,
	)
	if err != nil {
		return nil, nil, err
	}

	return cb, nil, nil
}

// prepareClientAuth follows the selected auth method, not whichever field
// happens to be set: a token file left over from another deployment must not
// silently replace the credential the operator chose.
func prepareClientAuth(cfg *config.Databricks, authMethod string, tokenSource oauth2.TokenSource, accountHostname string) databricks.Auth {
	accountID := cfg.AccountId
	databricksClientId := cfg.DatabricksClientId

	if authMethod == config.WorkloadIdentityFileAuthMethod {
		return databricks.NewTokenFederation(
			accountID,
			databricksClientId,
			accountHostname,
			databricks.FileSubjectTokenSource{Path: cfg.DatabricksOidcTokenFile},
		)
	}

	if authMethod == config.WorkloadIdentityC1AuthMethod && tokenSource != nil {
		return databricks.NewTokenFederation(
			accountID,
			databricksClientId,
			accountHostname,
			databricks.OAuth2TokenSubjectTokenSource{Source: tokenSource},
		)
	}

	return databricks.NewOAuth2(
		accountID,
		databricksClientId,
		cfg.DatabricksClientSecret,
		accountHostname,
	)
}

func resolveHosts(cfg *config.Databricks) (string, string, error) {
	// Environment variable, not a config field: a served config can set any field.
	// The bypass normalises like production and skips every host check, so the
	// test server's host:port values pass.
	if allowAnyHost() {
		hostname := databricks.NormalizeHost(cfg.Hostname)
		accountHostname := databricks.NormalizeHost(cfg.AccountHostname)
		if accountHostname == "" {
			accountHostname = databricks.GetAccountHostname(hostname)
		}

		return hostname, accountHostname, nil
	}

	hostname, err := databricks.ValidateHostname("hostname", cfg.Hostname)
	if err != nil {
		return "", "", err
	}

	if cfg.AccountHostname == "" {
		accountHostname, ok := databricks.LookupAccountHostname(hostname)
		if !ok {
			return "", "", uhttp.WrapErrors(codes.InvalidArgument,
				fmt.Sprintf("hostname %q: no account console is known for this suffix; use a cloud suffix such as cloud.databricks.com, or set account-hostname", cfg.Hostname),
				databricks.ErrNoAccountZone)
		}

		return hostname, accountHostname, nil
	}

	accountHostname, err := databricks.ValidateAccountHostname(cfg.AccountHostname)
	if err != nil {
		return "", "", err
	}

	return hostname, accountHostname, nil
}

// base-url replaces the workspace host, so it takes the same domain check.
// The test-server env var is the only bypass, matching hostname.
func validateBaseURL(raw string) error {
	if raw == "" || allowAnyHost() {
		return nil
	}

	u, err := url.Parse(raw)
	if err != nil {
		return uhttp.WrapErrors(codes.InvalidArgument,
			fmt.Sprintf("base-url %q: expected an absolute URL whose host is a Databricks domain", raw),
			fmt.Errorf("base-url: %w", err))
	}
	if u.Hostname() == "" {
		return uhttp.WrapErrors(codes.InvalidArgument,
			fmt.Sprintf("base-url %q: expected an absolute URL whose host is a Databricks domain", raw),
			fmt.Errorf("base-url is not an absolute URL"))
	}

	// u.Host keeps the port, so base-url refuses a non-default port the same
	// way hostname does.
	_, err = databricks.ValidateHostname("base-url", u.Host)
	return err
}
