![Baton Logo](./docs/images/baton-logo.png)

# `baton-databricks` [![Go Reference](https://pkg.go.dev/badge/github.com/conductorone/baton-databricks.svg)](https://pkg.go.dev/github.com/conductorone/baton-databricks) ![ci](https://github.com/conductorone/baton-databricks/actions/workflows/ci.yaml/badge.svg) ![verify](https://github.com/conductorone/baton-databricks/actions/workflows/verify.yaml/badge.svg)

`baton-databricks` is a connector for Databricks built using the
[Baton SDK](https://github.com/conductorone/baton-sdk). It communicates with the
Databricks API, to sync data about Databricks identities (users, groups and
service principals), roles, workspaces and Unity Catalog metastores, catalogs,
schemas, tables and volumes.

Check out [Baton](https://github.com/conductorone/baton) to learn more about the project in general.

# Prerequisites

To work with the connector, you can choose from multiple ways to run it, but the
main requirement is to have a Databricks account and its ID. You can find the ID
of an account, after you log into account platform and click on your username in
right top corner that will open a dropdown menu with the account ID along other
options.

Another requirement is to have valid credentials to run the connector with. The
connector authenticates as an account-level service principal that works across
the account and every workspace it has access to. It can prove it is that
service principal in three ways: with a client secret, which is the default,
with workload identity federation from a token file, or, for a C1-hosted
connector, with workload identity federation through a JWT that C1 signs. See
[Authentication](#authentication).

To set this up, create a service principal and add an OAuth secret (client ID
and secret) to it. You can do that by going to the user management tab and
clicking on the Service Principals tab. Then click on the Add Service principal
button and name it. You then need to add an OAuth secret to it by clicking on
the Generate secret button. You can use this secret to authenticate across all
workspaces that service principal has access to. This requires the service
principal to have the Account admin role on the Databricks account and the Admin
role on each workspace you want to sync.

Syncing Unity Catalog needs more than account admin on its own: the service
principal also has to be able to read the privileges recorded on each metastore.
See [Unity Catalog permissions](#unity-catalog-permissions) for the exact
requirement.

# Using Azure Databricks

To work with Azure Databricks, you need to provide the hostname flag.

```bash
baton-databricks --hostname "azuredatabricks.net"
```

# Getting Started

## brew

```
brew install conductorone/baton/baton conductorone/baton/baton-databricks

BATON_ACCOUNT_ID=account_id BATON_DATABRICKS_CLIENT_ID=client_id BATON_DATABRICKS_CLIENT_SECRET=client_secret baton-databricks
baton resources
```

## docker

```
docker run --rm -v $(pwd):/out -e BATON_ACCOUNT_ID=account_id BATON_DATABRICKS_CLIENT_ID=client_id BATON_DATABRICKS_CLIENT_SECRET=client_secret public.ecr.aws/conductorone/baton-databricks:latest -f "/out/sync.c1z"
docker run --rm -v $(pwd):/out ghcr.io/conductorone/baton:latest -f "/out/sync.c1z" resources
```

## source

```
go install github.com/conductorone/baton/cmd/baton@main
go install github.com/conductorone/baton-databricks/cmd/baton-databricks@main

BATON_ACCOUNT_ID=account_id BATON_DATABRICKS_CLIENT_ID=client_id BATON_DATABRICKS_CLIENT_SECRET=client_secret baton-databricks
baton resources
```

# Data Model

`baton-databricks` will fetch information about the following Databricks resources:

- Account
- Workspaces
- Groups
- Service Principals
- Users
- Roles
- Metastores
- Catalogs (under their metastore)
- Schemas (under their catalog)
- Tables (under their schema)
- Volumes (under their schema)

The connector fetches all resources from the account and every workspace the
service principal can access. To limit the scope, pass a comma-separated list of
workspaces to the `--workspaces` flag. Each entry can be a workspace name,
deployment name, or numeric workspace ID, matched case-insensitively.

`--workspaces` also scopes which metastores, catalogs, schemas, tables and
volumes sync: only a metastore attached to a listed workspace is synced, so
narrowing the list removes the other metastores and their grants from
ConductorOne. Catalogs must also be visible through a listed workspace, schemas
sync only under a synced catalog, and tables and volumes only under a synced
schema. A list that names no workspace on the account is rejected during
credential validation, before any sync runs.

Metastores, catalogs, schemas, tables, and volumes are Unity Catalog securables
and are opt-in: each resource type stays off until it is enabled for the
connector in ConductorOne. Each one syncs under its parent securable, so a type
syncs nothing unless every type above it is also enabled: schemas need Catalogs
and Metastores, and tables and volumes need Schemas as well. They all use the
existing OAuth credentials and configuration fields.

The opt-in is a ConductorOne setting, so it does not apply to the CLI. A local
run with no selection syncs every type, and it fails at catalog listing on a
service principal that does not own the metastore. Pass `--sync-resource-types`
to limit it, for example `--sync-resource-types account,user,group,metastore`.

## Authentication

The connector always authenticates as an account-level service principal, named
by `--databricks-client-id`. There is no personal access token (PAT) or
workspace-token option, and no username/password option.

`--auth-method` selects which credential is used. Fields for other methods are
ignored.

### Client secret (default)

Pass the service principal's OAuth secret to `--databricks-client-secret` (or
`BATON_DATABRICKS_CLIENT_SECRET`). The connector runs the OAuth client
credentials flow against the account token endpoint.

### Workload identity federation

Instead of a long-lived secret, the connector can present an externally issued
JWT that identifies the workload, such as a SPIFFE JWT-SVID or a Kubernetes
projected service account token, and exchange it for a short-lived Databricks
OAuth token ([RFC 8693](https://datatracker.ietf.org/doc/html/rfc8693)).

Create a [service principal federation policy](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-federation-exchange)
on the same service principal, trusting the issuer, subject and audience of that
JWT. Then select the method and point the connector at the token:

```
--auth-method workload-identity-file \
  --databricks-oidc-token-file /var/run/secrets/token
```

`--auth-method` (or `BATON_AUTH_METHOD`) is required here. Without it the
connector validates against the default method and asks for a client secret.

The file is read again on every token refresh, so whatever rotates it controls
the lifetime and the connector needs no restart.

This method runs the connector yourself: on the command line or in service mode.
A C1-hosted connector uses workload identity too, but C1 issues the JWT and the
hosted runtime selects the method, so there is no file and no flag to set. The
federation policy a hosted connector needs is in the connector documentation.

Nothing else changes: the exchange happens at the same account token endpoint,
and the resulting token is used for both account and workspace APIs.

### Validation

Either method requires a reachable account API. If the account API check fails
at startup, the connector fails validation rather than falling back to a
workspace-only sync, even when `--workspaces` is set.

To instead exclude specific workspaces from the sync, pass them to the
`--databricks-exclude-workspaces` flag (or the
`BATON_DATABRICKS_EXCLUDE_WORKSPACES` environment variable) as a comma-separated
list. Each entry can be a workspace name, deployment name, or numeric workspace
ID. Excluded workspaces and their roles are skipped entirely. A metastore
attached only to excluded workspaces is not synced, and its grants are removed
from ConductorOne. Catalogs reachable only through excluded workspaces, and their
schemas, tables and volumes, are also left out.

## Incremental sync

By default, `baton-databricks` does a full resync of every resource on every run.
You can opt into an additional, cheap pathway that polls a Databricks audit log
between full syncs to pick up access changes early. Full syncs still run as the
correctness backstop. Incremental sync picks up added and removed group
memberships, but deleted users, groups and service principals are only caught
by the next full sync.

Role assignments that Databricks stores in access-control rule sets (group roles
such as `roles/group.manager`, service principal roles, and the account
`marketplace.admin` role) are also only caught by the next full sync: the
connector does not read the audit events Databricks writes for rule-set
changes. A `roles/group.manager` change, for example, is logged as
`updateRuleSet` under the `accountsAccessControl` audit service, which the
connector does not query.

**Incremental sync is enabled by setting `--sql-warehouse-id` (or
`BATON_SQL_WAREHOUSE_ID`) and disabled by leaving it unset or empty.** There is
no separate on/off flag. The incremental-sync setup (warehouse found,
`system.access.audit` queryable, at least one workspace in sync scope) is not
checked at startup, so a misconfiguration never blocks full syncs or
provisioning. Instead, each event-feed poll fails with an error naming the
problem until it is fixed.

Incremental sync requires a reachable Account API to resolve audit events back
to synced resources, same as the rest of the connector. Audit events are only
resolved for workspaces in sync scope, so `--workspaces` and
`--databricks-exclude-workspaces` apply to incremental sync the same way they
apply to full syncs.

### Requirements

Incremental sync works only when all of the following are true:

- **Unity Catalog.** The SQL warehouse is in a workspace enabled for Unity
  Catalog, and the metastore is on Unity Catalog Privilege Model Version 1.0
  ([system tables
  requirements](https://docs.databricks.com/aws/en/admin/system-tables/)).
- **System tables.** The connector queries the `system.access.audit` system
  table, which Databricks currently offers as a Public Preview.
- **A SQL warehouse, preferably serverless.** Pass its ID with
  `--sql-warehouse-id`. Any warehouse works, including the **Starter
  Warehouse** Databricks creates in each workspace, so you don't need to create
  one.
- **Grants for the service principal** the connector authenticates as, on top of
  the Account admin role it already needs:
  - `USE CATALOG` on the `system` catalog
  - `USE SCHEMA` and `SELECT` on the `system.access` schema
  - `CAN USE` on the SQL warehouse

  For example, run as a metastore admin, replacing `<application-id>` with the
  service principal's application (client) ID:

  ```sql
  GRANT USE CATALOG ON CATALOG system TO `<application-id>`;
  GRANT USE SCHEMA, SELECT ON SCHEMA system.access TO `<application-id>`;
  ```

**We recommend a serverless SQL warehouse.** It starts in seconds, while a pro
or classic warehouse can take several minutes. Each statement gets up to 30
seconds on the initial request, including warehouse startup, then up to 5 more
minutes of polling. A statement still unfinished after that is cancelled, so a
poll can take close to 6 minutes before it fails with a `DeadlineExceeded`
error and is retried on the next poll. Serverless SQL warehouses require the
Premium plan or above.

**Incremental sync covers one cloud region.** `system.access.audit` holds
workspace-level events only for workspaces in the same cloud region as the
workspace that queries it; account-level events are global ([system tables
reference](https://docs.databricks.com/aws/en/admin/system-tables/)). The
connector finds the warehouse's workspace automatically by checking each
workspace the service principal can access, except those excluded with
`--databricks-exclude-workspaces`; the `--workspaces` allowlist does not limit
this search. It receives
incremental updates only for workspaces in that region. Workspaces in other
regions are still covered by full syncs.

Audit log entries are delivered with a delay, so the connector reads them about
four hours after they happen.

## Group provisioning

Account groups are provisioned as the authenticated service principal.
[Here](https://docs.databricks.com/aws/en/admin/users-groups/groups#:~:text=Types%20of%20groups%20in%20Databricks,permissions%20to%20identity%20federated%20workspaces.)
are the different types of groups in Databricks.

## Role provisioning

The account admin role and workspace entitlements (`workspace-access`,
`databricks-sql-access`, `allow-cluster-create`, `allow-instance-pool-create`)
can be granted and revoked.

A workspace entitlement can only be granted to a principal that is already
assigned to that workspace. Otherwise the grant fails with a
`FailedPrecondition` error; grant the workspace membership first.

Revoking workspace membership deletes the principal's whole workspace
assignment, so a principal that is also a workspace admin loses admin access
to that workspace too. This also applies to groups: revoking workspace
membership from a group removes the group's entire workspace assignment,
including admin access if the group is a workspace admin, so its members lose
it.

## Account provisioning

The connector creates account users and deletes them. Account creation requires an
email address and a display name in the profile.

## Account lifecycle actions

The `enable_user` and `disable_user` actions set an account user's active status.
Both take a required `user_id` argument: the Databricks account user ID, digits
only. Only the status changes; the user's permissions and memberships are kept.
Running an action on a user already in the target state succeeds. Databricks can
take a few minutes to apply the change. The service principal needs the
Account admin role.

## Unity Catalog

A metastore is the top of the Databricks Unity Catalog hierarchy. The resource
tree the connector syncs is:

```
account
├── workspace
│   ├── role
│   └── group (the built-in `admins` group only)
├── user
├── group
├── service principal
└── metastore
    └── catalog
        └── schema
            ├── table
            └── volume
```

A metastore exposes its privileges as entitlements (`CREATE_CATALOG`,
`READ_METADATA`, `USE_SHARE` and so on) plus a non-grantable `owner`. A
privilege held by a group is expandable, so ConductorOne resolves the group's
members as holders.

The built-in workspace admins group is synced under its workspace as
`admins (<workspace name>)`, when metastores, groups and workspaces are all in the
sync. Only the members the account holds are synced: a workspace-local identity has
no account resource to point a grant at. Both the metastore privileges this group
holds and its own membership are read-only, and a grant or revoke on either fails
with a `FailedPrecondition` error. Databricks does not allow granting a metastore
privilege back to this group after revocation.

`MANAGE` and `ALL_PRIVILEGES` are not offered: Databricks rejects both at the
metastore level.

`ALL_PRIVILEGES` names a set of privileges, not a single privilege. Revoking it
removes every privilege in the set, including privileges that were granted in
their own right. The connector reports those grants with the revoke. On a
tenant where connector-reported grant revocation is on, C1 retires them at
once. It is a per-tenant setting; ask the C1 Support team to turn it on.
Without it, C1 keeps showing those grants until the next sync. Privileges
outside the set, such as `MANAGE`, `READ_METADATA` and `EXTERNAL_USE_SCHEMA`,
are untouched. If the principal no longer holds `ALL_PRIVILEGES`, the revoke is
reported as already done and nothing is sent.

The reverse case is not reconciled. While a principal holds `ALL_PRIVILEGES`, it
has every privilege in the set. Revoking one of them removes its row, and C1
stops showing the grant, but the access remains through `ALL_PRIVILEGES`. Revoke
`ALL_PRIVILEGES` to remove it.

A metastore lives on the account plane, but its privileges are read through a
workspace attached to it. The connector picks that workspace itself: the first
running one in scope where it can read every privilege, which it proves by
owning the metastore or by holding Admin directly on that workspace. Grant and
Revoke resolve the same route from the metastore id.

A metastore is synced only while a workspace this sync can use is attached to
it. The connector never guesses when the answer is unknown:

| Attached workspace | Result |
|--------------------|--------|
| `RUNNING` and in scope | the metastore syncs through it |
| `PROVISIONING`, `NOT_PROVISIONED` | still changing, so the metastore is kept and the sync fails with `FailedPrecondition` until a workspace is `RUNNING` |
| `CANCELLING` | the workspace is being deleted and will not become `RUNNING`, so the metastore is kept and the sync fails until that workspace is gone or another attached one is `RUNNING` |
| `FAILED`, `BANNED`, or a status Databricks does not document | will not become `RUNNING`, so it is skipped; a metastore left with no other workspace is not synced |
| metastore workspace list unreadable (401, 403, 404) | unknown, so the metastore is kept and the sync fails naming that list |
| workspace permission list unreadable (401, 403, 404) | treated as not Admin on that workspace; the sync then fails with the usual missing-standing error, which does not name this list |

A sync that fails on an attached workspace that is not `RUNNING` names that
workspace and its status.

A metastore is left out of the sync only when the answer is known: every
attached workspace is out of scope or unusable. Leaving it out is what makes
ConductorOne remove it and its grants, so an unknown answer must not take that
path.

Catalog discovery visits every running workspace in scope attached to the
metastore, so catalogs bound to only some workspaces are included. Each catalog
appears once under its metastore. The built-in `system` catalog and all catalogs
Databricks identifies as `SYSTEM_CATALOG` (including `samples` when it has that
type) are excluded, regardless of ownership. The read-only `information_schema`
that Databricks creates in every catalog is skipped too, because its privileges
cannot be granted.

The connector reports the privileges assigned directly on each metastore,
catalog, schema, table and volume. Databricks passes privileges down the hierarchy, but a
connector does not report a privilege on the level below the one it was
assigned on: a user with `SELECT` on a catalog holds no `SELECT` grant on its
schemas or their tables in ConductorOne.

ConductorOne identifies a catalog by its name, and a schema, table and volume by their
full name (`<catalog>.<schema>`, `<catalog>.<schema>.<name>`). Renaming any of
them in Databricks appears in ConductorOne as the removal of the old resource and its
grants and the creation of a new one. A rename higher up does the same to
everything under it: a catalog rename re-keys its schemas and their tables and
volumes.

A workspace that refuses the catalog listing itself (401, 403, 404) leaves which
catalogs exist unknown, so the sync fails with `FailedPrecondition` naming the
metastore and that workspace instead of reporting a short list. Assign the
service principal **Admin** on that workspace, or leave it out with `workspaces`
or `databricks-exclude-workspaces`.

## Unity Catalog provisioning

A privilege on a metastore, catalog, schema, table or volume can be granted to
and revoked from a user, group or service principal, except a metastore
privilege held by the built-in workspace admins group, which is read-only. The
`owner` entitlement is read-only too: granting or revoking it fails with an
`InvalidArgument` error. `ALL_PRIVILEGES` on a view or a metric view and `MODIFY`
on a streaming table are reported when held and cannot be requested. `REFRESH`
can be requested only on a materialized view or a streaming table. `INSERT`,
`UPDATE` and `DELETE` on a table are in Beta at Databricks, and a grant fails on
a workspace where they are not enabled.

A foreign table syncs as a table. The connector does not offer `DELETE`,
`INSERT`, `MODIFY` or `UPDATE` on it, and does not report one that a principal
already holds.

If a securable becomes unreachable, provisioning must distinguish deletion from
a workspace binding or visibility change. Requests can fail with
`FailedPrecondition` when deletion cannot be proved.

## Unity Catalog permissions

The service principal must own the metastore, or be assigned **Admin** directly
on at least one running workspace attached to it. Admin inherited only through a
group is not enough. Databricks answers an under-permissioned read with HTTP 200
and only the rows the caller may see, so the connector reads a metastore only
through a workspace that passes that check. When no attached workspace does, the
sync fails and ConductorOne keeps the grants it already has.

Responses are cached per host. Two workspace deployments answer the same paths,
such as `/unity-catalog/catalogs`, and the shared HTTP cache keys on path, query
and headers with no host component, so the connector adds the host to the key.
Without it one workspace's listing would be served for another.

Listing the catalogs requires the service principal to own the metastore:
the owner field is either the service principal's own application ID or an
account group the service principal is a direct member of. Membership through a
nested group does not count. Databricks takes a few minutes to apply a new
membership, so wait before syncing after adding the service principal to the
owning group. A service principal that is not the owner fails the sync,
including a workspace Admin, so ConductorOne keeps the catalogs that principal
cannot see. Owning a
catalog, or holding `USE_CATALOG` on it, makes that catalog appear; `MANAGE`
alone does not. Neither makes the other catalogs appear, and neither proves the
list is complete.

That refusal ends the whole run, not only the catalog pass. The connector
returns `PermissionDenied`, which the SDK treats as a failure rather than a
warning, so the sync exits non-zero and ConductorOne keeps what it already has
for every type in that sync, principals included. Turning Catalogs on therefore
makes metastore ownership a prerequisite for the sync as a whole. `Validate`
does not catch it: it exercises the account plane, not ownership of each
metastore, so a connector that validates can still fail every sync. The same
holds when an in-scope workspace answers the catalog listing with 401, 403 or
404: the connector cannot tell which catalogs that workspace would have shown,
so it fails naming that workspace instead of guessing. Leave it out with `--workspaces`
or `--databricks-exclude-workspaces`.

Granting or revoking a catalog privilege requires the service principal to own
the metastore or the catalog itself, hold `MANAGE` on the catalog, or have Admin
assigned directly on the workspace whose admins group owns that catalog.
Ownership is matched against the service principal's own application ID, so a
catalog owned by a group it belongs to does not count. That check does not fail
the sync: listing catalogs already requires metastore ownership, and that owner
can read every privilege on them. An incomplete privilege list fails the grant
or revoke rather than writing from the rows the caller can see.

Schemas sync only under a synced catalog and metastore, so the service
principal must own the metastore, as described above. Admin assigned
directly on a workspace, or `MANAGE` and `USE_CATALOG` on a catalog, does not
replace that: the sync fails at catalog listing with `cannot list every catalog
of metastore <id>`, before any schema is listed. The metastore owner lists every
schema and reads every privilege on each one.

To grant or revoke a schema privilege, the connector requires the service
principal to own the metastore, the catalog or the schema. Ownership counts only
when the service principal itself is the owner. A group it belongs to counts
only for the metastore. Otherwise it must hold `MANAGE` on the
schema or on the catalog above it, or have Admin assigned directly on the
workspace whose admins group owns the catalog. `USE_SCHEMA` and
`ALL_PRIVILEGES` on the catalog do not replace `MANAGE`: without `MANAGE` or
ownership, the grant or revoke fails with `cannot read every privilege on
schema <name> through workspace <workspace>`.

Tables and volumes sync only under a synced schema, so syncing them also
requires the service principal to own the metastore.

To read a table's or a volume's full grants list, or to grant or revoke one of
its privileges, the service principal must own the metastore, the catalog, the
schema or the object itself. Ownership counts only when the service principal
itself is the owner. A group it belongs to counts only for the metastore.
Otherwise it must hold `MANAGE` on the object, its schema or its
catalog, or have Admin assigned directly on the workspace whose admins group
owns the catalog. `ALL_PRIVILEGES` is not enough. Without `MANAGE` or
ownership, the grant or revoke fails with `cannot read every privilege on
table <name> through workspace <workspace>`, or `volume <name>` for a volume.

The connector requests the `all-apis` OAuth scope. Each resource type declares
the scopes, roles and privileges it needs, so `./baton-databricks capabilities`
reports them per type.

# Contributing, Support and Issues

We started Baton because we were tired of taking screenshots and manually
building spreadsheets. We welcome contributions, and ideas, no matter how
small&mdash;our goal is to make identity and permissions sprawl less painful for
everyone. If you have questions, problems, or ideas: Please open a GitHub Issue!

See [CONTRIBUTING.md](https://github.com/ConductorOne/baton/blob/main/CONTRIBUTING.md) for more details.

# `baton-databricks` Command Line Usage

```
baton-databricks

Usage:
  baton-databricks [flags]
  baton-databricks [command]

Available Commands:
  capabilities       Get connector capabilities
  completion         Generate the autocompletion script for the specified shell
  config             Get the connector config schema
  health-check       Check the health of a running connector
  help               Help about any command

Flags:
      --account-hostname string                          The hostname used to connect to the Databricks account API. If not set, it will be calculated from the hostname field. ($BATON_ACCOUNT_HOSTNAME)
      --account-id string                                required: The Databricks account ID used to connect to the Databricks Account and Workspace API ($BATON_ACCOUNT_ID)
      --auth-method string                               ($BATON_AUTH_METHOD)
      --client-id string                                 The client ID used to authenticate with ConductorOne ($BATON_CLIENT_ID)
      --client-secret string                             The client secret used to authenticate with ConductorOne ($BATON_CLIENT_SECRET)
      --databricks-client-id string                      required: The Databricks service principal's client ID used to connect to the Databricks Account and Workspace API ($BATON_DATABRICKS_CLIENT_ID)
      --databricks-client-secret string                  required: The Databricks service principal's client secret used to connect to the Databricks Account and Workspace API ($BATON_DATABRICKS_CLIENT_SECRET)
      --databricks-exclude-workspaces strings            Workspaces to exclude from sync, identified by workspace name, deployment name, or numeric workspace ID. Mutually exclusive with workspaces. ($BATON_DATABRICKS_EXCLUDE_WORKSPACES)
      --databricks-oidc-token-file string                required: Path to a file holding an externally issued JWT identifying the workload. The file is read again on every token refresh, so an external rotation is picked up without a restart. ($BATON_DATABRICKS_OIDC_TOKEN_FILE)
      --external-resource-c1z string                     The path to the c1z file to sync external baton resources with ($BATON_EXTERNAL_RESOURCE_C1Z)
      --external-resource-entitlement-id-filter string   The entitlement that external users, groups must have access to sync external baton resources ($BATON_EXTERNAL_RESOURCE_ENTITLEMENT_ID_FILTER)
      --external-resource-traits strings                 Resource type traits (e.g. "user", "group", "app") to sync and match from the external resource c1z. When unset the matcher falls back to user and group; passing this flag replaces the full set rather than adding to it. ($BATON_EXTERNAL_RESOURCE_TRAITS)
  -f, --file string                                      The path to the c1z file to sync with ($BATON_FILE) (default "sync.c1z")
      --health-check                                     Enable the HTTP health check endpoint ($BATON_HEALTH_CHECK)
      --health-check-port int                            Port for the HTTP health check endpoint ($BATON_HEALTH_CHECK_PORT) (default 8081)
  -h, --help                                             help for baton-databricks
      --hostname string                                  The Databricks hostname used to connect to the Databricks API ($BATON_HOSTNAME) (default "cloud.databricks.com")
      --http-timeout-seconds int                         HTTP client timeout in seconds (max 1800) ($BATON_HTTP_TIMEOUT_SECONDS) (default 300)
      --keep-previous-sync-c1z                           Keep the previously synced c1z on disk to enable ETag replay across service-mode syncs (requires a connector that supports ETag replay; costs one c1z of local disk) ($BATON_KEEP_PREVIOUS_SYNC_C1Z)
      --log-format string                                The output format for logs: json, console ($BATON_LOG_FORMAT) (default "json")
      --log-level string                                 The log level: debug, info, warn, error ($BATON_LOG_LEVEL) (default "info")
      --log-level-debug-expires-at string                The timestamp indicating when debug-level logging should expire ($BATON_LOG_LEVEL_DEBUG_EXPIRES_AT)
      --log-path strings                                 The file path to write logs to ($BATON_LOG_PATH)
      --otel-collector-endpoint string                   The endpoint of the OpenTelemetry collector to send observability data to (used for both tracing and logging if specific endpoints are not provided) ($BATON_OTEL_COLLECTOR_ENDPOINT)
      --parallel-sync                                    Deprecated: use --workers instead. ($BATON_PARALLEL_SYNC)
  -p, --provisioning                                     This must be set in order for provisioning actions to be enabled ($BATON_PROVISIONING)
      --skip-entitlements-and-grants                     This must be set to skip syncing of entitlements and grants ($BATON_SKIP_ENTITLEMENTS_AND_GRANTS)
      --skip-full-sync                                   This must be set to skip a full sync ($BATON_SKIP_FULL_SYNC)
      --sql-warehouse-id string                          Setting this enables incremental sync; leaving it empty disables it. ID of the Databricks SQL warehouse used to query the system.access.audit log between full syncs, so access changes show up before the next full sync (deleted users, groups and service principals are still only caught by full syncs). The warehouse can be in any workspace not excluded by databricks-exclude-workspaces, in the same cloud region as the workspaces to update incrementally; Databricks only exposes workspace-level audit events for that region. The connector discovers the warehouse's workspace automatically. ($BATON_SQL_WAREHOUSE_ID)
      --storage-engine string                            The storage engine to use when opening the sync c1z file: sqlite or pebble. Defaults to pebble when unset. ($BATON_STORAGE_ENGINE)
      --sync-resource-types strings                      The resource type IDs to sync ($BATON_SYNC_RESOURCE_TYPES)
      --sync-resources strings                           The resource IDs to sync ($BATON_SYNC_RESOURCES)
      --task-concurrency int                             The number of Baton tasks to run concurrently in service mode. Tasks may include sync, grant, revoke, and more. Minimum value is 1, maximum value is 100. ($BATON_TASK_CONCURRENCY) (default 3)
      --ticketing                                        This must be set to enable ticketing support ($BATON_TICKETING)
  -v, --version                                          version for baton-databricks
      --workers int                                      The number of sync workers to use. -1 for auto-detect, 0 for sequential, >0 for parallel ($BATON_WORKERS)
      --workspaces strings                               Limit syncing to the specified workspaces, identified by workspace name, deployment name, or numeric workspace ID. Mutually exclusive with databricks-exclude-workspaces. ($BATON_WORKSPACES)

Use "baton-databricks [command] --help" for more information about a command.
```
