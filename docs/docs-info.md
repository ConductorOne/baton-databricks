While developing the connector, please fill out this form. This information is needed to write docs and to help other users set up the connector.

## Connector capabilities

1. What resources does the connector sync?

   > The connector syncs the Databricks account, workspaces, users, groups, service principals, and roles.
   >
   > It also syncs Unity Catalog metastores and their catalogs. Both resource types are opt-in — each stays off until enabled per resource type in C1.

2. Can the connector provision any resources? If so, which ones?

   > Yes:
   >
   > - **User accounts**: create and delete account users.
   > - **Entitlements**: grant and revoke role and membership assignments on accounts, workspaces, groups, service principals, and roles.
   > - **Account lifecycle actions**: `enable_user` and `disable_user` set an account user's active status (account level only; permissions and memberships are kept).
   > - **Unity Catalog privileges**: grant and revoke a metastore or catalog privilege for a user, group or service principal. The `owner` entitlement is read-only and cannot be granted or revoked.

## Connector credentials

1. What credentials or information are needed to set up the connector? (For example, API key, client ID and secret, domain, etc.)

   > The connector requires a Databricks account ID and a service principal OAuth client ID. It syncs the account and every workspace that service principal can access. The service principal is then authenticated in one of three ways:
   >
   > - **OAuth client secret** (default): the service principal's OAuth client secret.
   > - **Workload identity federation**: an externally issued JWT identifying the workload, such as a SPIFFE JWT-SVID or a Kubernetes projected service account token, read from a file. The connector exchanges it for a short-lived Databricks token, so no long-lived secret is stored. This requires a service principal federation policy in Databricks. It is available only when you run the connector yourself, on the command line or in service mode, and is selected with `--auth-method workload-identity-file`.
   > - **Workload identity federation (C1-hosted)**: C1 signs a short-lived JWT for the connector, and Databricks exchanges it for a short-lived token. No credential is stored. The hosted runtime selects this method; it is not available from the command line.
   > - **Catalog sync** uses these same credentials and adds no configuration fields.
   >
   > The authentication method selects the credential.
   >
   > Google Cloud Platform and Azure Databricks customers also provide their Databricks domain, such as `gcp.databricks.com` or `azuredatabricks.net`. Account Hostname is optional: the connector derives it from Hostname when unset.

2. For each item in the list above:
   - How does a user create or look up that credential or info? Please include links to (non-gated) documentation, screenshots (of the UI or of gated docs), or a video of the process.

     > - **Account ID**: in the Databricks account console, open the menu next to your username in the upper-right corner; the account ID is shown there.
     > - **OAuth client ID and secret**: follow the [Databricks OAuth (M2M) documentation](https://docs.databricks.com/en/dev-tools/auth/oauth-m2m.html) to create a service principal and generate an OAuth secret.
     > - **Workload identity federation**: follow the [Databricks OAuth token federation documentation](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-federation-exchange) to add a federation policy to that same service principal. For a self-run connector, the JWT comes from the workload's own platform, not from Databricks.
     > - **Workload identity federation (C1-hosted)**: add a federation policy to that same service principal. Point it at the C1 OIDC issuer `<tenant endpoint>/auth/v1/workload-identity`, which publishes its own discovery document and JWKS. The audience is the Databricks OAuth client ID, and the subject is `c1:tenant/<tenant id>/app/<app id>/connector/<connector id>`.
     > - **Deployment name**: the subdomain in the workspace URL (not the numeric workspace ID).

   - Does the credential need any specific scopes or permissions? If so, list them here.

     > The credential must have admin access to each resource it reads or writes: account-admin on the Databricks account (for account-level sync and provisioning) and workspace-admin assigned directly to the service principal on each workspace being synced (Admin inherited only through a group is not enough).
     >
     > The OAuth token carries scopes on top of that. The connector requests `all-apis`, which covers the four it uses: `unity-catalog` (the securables and the permissions endpoint), `scim` (account principals), `access-management` (roles and workspace permission assignments) and `provisioning` (the account workspaces listing).
     >
     > Unity Catalog adds a third layer on top of scopes and roles: standing on the securable itself. For each metastore being synced, the service principal must either own the metastore or be assigned Admin directly on at least one running workspace attached to it. Without that standing the sync fails, and ConductorOne keeps the grants it already has.
     >
     > Catalog grants require metastore ownership, catalog ownership, effective `MANAGE` on the catalog, or direct Admin on the workspace whose `_workspace_admins_…` group owns the catalog. `ALL_PRIVILEGES` does not include `MANAGE`. A non-owner using `MANAGE` also needs `USE_CATALOG` for discovery.

   - If applicable: Is the list of scopes or permissions different to sync (read) versus provision (read-write)? If so, list the difference here.

     > No separate OAuth scopes. Catalog writes run the same trust check as reads, so they require metastore or catalog ownership, `MANAGE` on the catalog, or direct Admin on the workspace whose admins group owns it; proving a catalog absent requires metastore ownership.

   - What level of access or permissions does the user need in order to create the credentials? (For example, must be a super administrator, must have access to the admin console, etc.)

     > Account admin access to the Databricks account console (to create the service principal and OAuth secret), and workspace admin on each workspace being synced.

## Limitations

- **Direct grants only.** Databricks inherits privileges downward. The connector reports the assignments stored on the object. The inheritance endpoint does not return principal IDs.
- **Full grants visibility is required.** Metastore ownership or direct workspace Admin permits metastore reads. Catalog reads require one of the catalog permissions listed above; workspace Admin applies only when that workspace's admins group owns the catalog. Admin inherited through a group does not count. The sync fails instead of reporting a partial list, so C1 keeps the grants it already has.
- **Ownership is read-only.** It is shown and cannot be granted or revoked. An owner that is not an account identity (`System user`, `_workspace_admins_…`) is not shown.
- **Workspace admins discovery.** The group is synced only when metastores, groups and workspaces are all in the sync. A RUNNING workspace declares its `admins` group as a child, named `admins (<workspace name>)` because Databricks gives every workspace a group of that name and one metastore can serve several of them. Only members the account holds are emitted, because workspace-local identities are not synced. A privilege row whose workspace can still become RUNNING fails the sync, so the missing group is not read as revoked access; a row whose workspace is cancelling is skipped, because that workspace never becomes RUNNING.
- **Workspace admins privileges are read-only.** Metastore assignments to `_workspace_admins_<workspace_name>_<workspace_id>` resolve to that workspace's `admins` group, including its membership expansion, and the configured workspace allowlist and exclusions apply. The grants are immutable, and a grant or revoke that arrives anyway is refused with `FailedPrecondition` before any write: Databricks permits revoking these system grants but does not allow granting them back. The same refusal covers the group's membership. See [Workspace admin privileges](https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges/admin-privileges#workspace-admin-privileges-when-workspaces-are-enabled-for-unity-catalog-automatically).
- **No `MANAGE` or `ALL_PRIVILEGES` on a metastore.** Databricks rejects both, so they are not offered.
- **`ALL_PRIVILEGES` names a set, and revoking it clears the set.** Databricks stores `ALL_PRIVILEGES` as a single token and resolves the set at access-check time, so the privileges it covers are never written to the row: "ALL PRIVILEGES implies all applicable privileges for a specific object type, and Databricks doesn't explicitly grant each individual privilege", and "[To maintain backward compatibility, ALL PRIVILEGES is evaluated at the time permissions checks are made](https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges/privileges)". Revoking it is documented as clearing the set: "When ALL PRIVILEGES is revoked, both the ALL PRIVILEGES grant and any individual privileges implied by it are removed. The EXTERNAL USE SCHEMA, EXTERNAL USE LOCATION, MANAGE, and READ METADATA privileges are not affected." The vendor page does not say what happens to a privilege granted in its own right that the set also covers; measured, it is removed as well. The connector sends the removal unchanged and does not grant anything back: compensating would make a revoke of one entitlement write privileges C1 did not ask for, and the request is not atomic with the pre-read, so a privilege another writer removed in between would be granted again. What the removal took beyond the privilege it named is reported with a `GrantsRevoked` annotation, built by comparing the row the pre-read returned with the row the `PATCH` echoed. C1 acts on that annotation only on a tenant with `FEATURE_FLAG_ID_CONNECTOR_REPORTED_GRANT_REVOCATION` enabled; the flag is `SKU_MANUAL`, so it is part of a SKU and turned on per tenant, and without it C1 ignores the annotation and shows the retired grants until the next sync. The echo carries the principal's resulting privileges, measured on 2026-12-03: removing `ALL_PRIVILEGES` from `[ALL_PRIVILEGES, MANAGE, SELECT, USE_CATALOG]` echoed `[MANAGE]`, matching a follow-up read. A privilege the connector does not offer as an entitlement is left out of the annotation. Measured on 2026-12-03 against catalog `qa_cxh2722` on metastore `5b280001-…`: of the 31 privileges the API accepts on a catalog, a row holding all of them kept exactly `EXTERNAL_USE_SCHEMA`, `MANAGE` and `READ_METADATA` after `{"remove":["ALL_PRIVILEGES"]}`, and lost the other 27. `EXTERNAL_USE_LOCATION` is rejected on a catalog (`not applicable to this entity`). The Databricks UI's own permissions editor produces the same result: revoking the `ALL PRIVILEGES` row of a principal holding `ALL PRIVILEGES` and `SELECT` left the principal with neither. `ALL_PRIVILEGES` is not applicable at the metastore level, so that level is unaffected, and it is the only token that behaves this way: every privilege this connector offers was removed one at a time from a row holding all of them, on a catalog and on the metastore (17 tokens), and only `ALL_PRIVILEGES` took anything else with it. Re-measure with the same sweep before relying on it.
- **The Hive-era aliases are rewritten when the request is written, not resolved when access is checked.** Databricks accepts `USAGE` and `CREATE` on a catalog or a schema and stores the privileges they stand for, which depend on the securable and are not always one: on a catalog `USAGE` becomes `USE_CATALOG` and `CREATE` becomes `CREATE_SCHEMA`, and on a schema `USAGE` becomes `USE_SCHEMA` and `CREATE` becomes `CREATE_FUNCTION` and `CREATE_TABLE` together. `CREATE_VIEW` is rejected on both. A remove addressed with an alias clears that expansion and nothing else, so unlike `ALL_PRIVILEGES` it does not reach a privilege the principal holds in its own right. The aliases never read back, so they never become entitlements, and provisioning refuses them with `InvalidArgument`: `<alias> is a legacy alias Databricks rewrites; use the explicit privilege`. The message names the alias and not the privilege to use, because there is no single one to name. Measured on 2026-12-03 (CXH-4230).
- **A privilege covered by a held `ALL_PRIVILEGES` cannot be revoked on its own.** Removing it deletes its row, so C1 stops showing the grant, but the principal keeps the access through the set. The connector reports the revoke as applied because the row is gone. Revoking `ALL_PRIVILEGES` is what removes the access. Not reconciled: doing so would mean refusing the revoke or expanding it, and both change what a single entitlement means.
- **Read through one running workspace.** Privileges are not served on the account plane. The connector reads each metastore through the first running workspace in scope where it can see every privilege. With no running workspace in scope, the metastore is not synced and ConductorOne removes it. A workspace that is still provisioning fails the sync until it is `RUNNING`. A workspace being deleted does the same, and the error names it and its status: pruning the metastore while the deletion runs would report it as gone and delete its grants, and the wait ends on its own when the account stops listing the workspace. An unreadable assignment list fails the sync and ConductorOne keeps the metastore.
- **`workspaces` scopes metastores.** An allowlist that names no workspace on the account fails at credential validation, before any sync.
- **Catalogs are opt-in.** The resource type is off until it is turned on from the connector's configuration page in C1.
- **Catalog discovery visits every attached workspace in scope.** The connector asks each running workspace attached to the metastore, including for `ISOLATED` catalogs bound to only some workspaces. Each catalog name is kept once per metastore. A catalog bound only to workspaces the sync excludes is not listed, and C1 removes it with its grants.
- **A catalog is keyed by its name.** `CatalogInfo` exposes no immutable catalog id (only `name` and the derived `full_name`), so the resource id is `<metastore id>::<name>`. The update API accepts `new_name`, so an owner can rename a catalog; a rename re-keys the resource and its grants.
- **System catalogs are excluded regardless of ownership.** The built-in `system` catalog and any catalog with `CatalogType == "SYSTEM_CATALOG"` are excluded, including `samples` when it has that type.
- **Seeing a catalog needs more than `MANAGE`.** The list holds the catalogs the service principal owns or holds `USE_CATALOG` on, or every catalog when it is the metastore admin. `MANAGE` alone reads a catalog's privileges but does not make it appear.
- **Not synced yet:** schemas, tables, volumes, functions, registered models, external locations, storage credentials, connections, shares, recipients, and tags.
