<!--
  Served live as the ternodbi://changelog MCP resource (src/terno_dbi/mcp/surface.py) —
  an agent reads this to decide whether a capability exists yet, not a person
  skimming release notes. Keep entries factual, specific, and short: what broke,
  what changed, why it matters to a caller. No adjectives, no "excited to
  announce," nothing that isn't true of the code as of this version.

  Entries begin at 0.1.33; everything earlier is in git history only.
-->

# Changelog

## 1.0.40.3

- `stream` with `max_rows` sets the query's own row limit (LIMIT, TOP or
  FETCH FIRST, whichever is smaller) instead of wrapping the query in
  `SELECT * FROM (...) LIMIT n`. Queries starting with WITH and queries with a
  trailing `;` no longer fail when `max_rows` is set. Statements that are not
  a single query are passed through unchanged and still rejected by the shield.

## 1.0.40.2

- Memories live in a tree per datasource (plus one global tree): the root
  holds an overview, then domains (`sales`) and sub-domains
  (`sales/secondary`). New `MemoryNode` model; `Memory` gains `node` (NULL =
  root) and `kind` (`rule | metric | fact | procedure | example | preference |
  reference`). A `rule` applies to everything under its node; every other kind
  applies only to itself. Existing memories stay at their root, with `kind`
  set from `memory_type`.
- New REST endpoints under `/api/query/memory/`: `tree/`, `node/` (one node
  with every rule that applies there in full), and `node/create|edit|move|delete/`
  (org-write only). `save` and `edit` take `path` and `kind`; `edit` can move
  or re-kind a memory without `old_string`. Write responses include the node.
- On `/mcp/preview` only: `memory_tree`, `open_memory_node` and the four node
  write tools, plus `path`/`kind` on `save_memory`/`edit_memory`. `/mcp` is
  unchanged.
- Memory export includes the nodes; import creates them first and converts
  the earlier `domain_path`/`kind='domain'` format.

## 1.0.40.1

- `/api/query/datasources/<id>/stream/` serves Apache Arrow IPC when the request
  sends `Accept: application/vnd.terno.arrow-stream`.
  `execute_streaming_query_framed` frames Arrow record batches behind a 5-byte
  header (one type byte, 4-byte big-endian length) and carries errors and
  `__done__` as control frames. A request without that `Accept` value still gets
  NDJSON from `execute_streaming_query`, whose output is byte-for-byte
  unchanged.

- On Databricks the Arrow path calls `fetchmany_arrow` on the raw DBAPI cursor,
  so results never pass through the connector's Arrow-to-pandas-to-namedtuple
  conversion. NDJSON built one Python dict per row and repeated every column
  name on every row: a 937k-row query held a 1 GB sandbox at its cgroup limit
  with 21,754 reclaim events, which OOM-killed the kernel. The Arrow path peaks
  at 217 MiB for the same row and column count. A cursor without
  `fetchmany_arrow` falls back to NDJSON.

- Arrow carries each column's source type, where NDJSON stringified it. A
  `date32` column that arrived as `str` now arrives as `object` holding
  `datetime.date`, and timestamps arrive as `datetime64`. Callers doing string
  operations on a date column must change.

## 1.0.40

- `execute_streaming_query` fetches rows with `fetchmany(yield_size)` instead of
  iterating the result. On Databricks every `fetchone` runs a full
  Arrow-to-pandas conversion, so row-by-row iteration cost ~700us per row: a
  937k-row query took 672s and timed out. Batched fetches bring it to 18s.
  `yield_size` now sets the wire chunk size as well as the fetch size.

- `/slack/claim` is accepted as a connector redirect target. A Slack install
  started without a Terno session carries `next=/slack/claim/?token=...`
  through sign-in; self-hosted deployments dropped it, so the user landed on
  `/` and the install never finished. Hosted was unaffected, since the
  provisioner's copy of this list already had the path.

- `/api/query/health/` and `/api/query/info/` report the installed package
  version instead of a hardcoded `1.0.0`, which had not moved since it was
  written. Both read `terno_dbi.__version__`, which comes from package
  metadata, so they cannot drift from `pyproject.toml`.
- The MCP servers report their own version in `initialize`. With no `version=`
  the SDK substitutes its own, so clients displayed the `mcp` library version
  (`1.30.0`) as TernoDBI's. Affects `ternodbi-query`, `ternodbi-admin` and the
  merged `terno` server.
- TernoDBI can be installed from the MCP Registry as a local stdio server
  (`uvx --from terno-dbi dbi-mcp query`). The registry entry previously listed
  only the hosted endpoint, so there was no way to run it from the registry on
  your own machine.

## 1.0.38

- Partial OAuth grants are detected. Google, Meta and Instagram Login let the
  user untick single permissions; a connection missing one its connector needs
  is stored as needing a reconnect (`auth_status=expired`) with `auth_error`
  naming the permission, instead of as connected. Permissions only some
  features use (YouTube revenue, Instagram publishing/comments, Pages extras)
  do not block. See `terno_dbi.connectors.api.auth.grants`.
  - Meta grants are read from `/me/permissions`; Instagram Login's from the
    token response. Meta re-offers declined permissions (`auth_type=rerequest`).
  - Account listing, field listing and queries on such a source fail with
    `AUTH_EXPIRED` (`retriable: false`) before calling the provider.
  - Every `AUTH_EXPIRED`/`AUTH_REVOKED` error from the API query endpoints
    (sync calls and query jobs) carries `details.reconnect_url`, so a caller
    can hand the user the link instead of retrying.
  - Connector cards carry `missing_permissions` (consent-screen labels). The
    browser accounts endpoint adds `code` and `reconnect: true` to errors that
    only a reconnect fixes.
  - A Google 403 for an insufficient scope is `AUTH_EXPIRED`; other Google 403s
    name Google's reason.
  - `manage.py audit_connector_grants [--apply]` finds (and marks) connected
    sources whose stored grant lacks a required permission.
- The OAuth callback returns the user to `return_to` on failure with
  `connector_error=<key>&reason=<code>` (`declined`, `missing_permission`,
  `link_expired`, `failed`, or a provider code such as `no_org`). Without
  `return_to` it shows the message as before.
- Upgrade note: a connection is judged against what its own consent asked
  for (`REQUESTED_SCOPES`, recorded from this version). Sources connected
  earlier are marked only when they hold none of the connector's required
  scopes, so a connector that has since asked for more (Sheets moved from
  `drive.metadata.readonly` to `drive.readonly`) is not reported as declined.
  Run `audit_connector_grants` without `--apply` first to see what it would
  mark. A Google 403 for a missing scope marks the source as needing a
  reconnect. Write actions check grants too.
- YouTube: the `Members` report is removed. Its scope was never requested, so
  it could not run.

## 1.0.37

- Admin checks are per organisation. They read the permissions on the user's
  groups in that organisation (`OrganisationUser.groups`) instead of the global
  `user.groups` "Org Admin" group, which made an admin of one organisation an
  admin of every organisation they joined. See `terno_dbi.core.org_permissions`.
  - Connect and manage connector sources: the owner, a superuser, or
    `core.add_datasource`.
  - Write access over MCP/OAuth: a superuser or `core.use_dbi_admin_mode`
    (new permission).
- The connector account allowlist is matched against the caller's groups in
  the datasource's organisation, not their global groups.
- Migration: each member of the global "Org Admin" group (or
  `TERNO_ORG_ADMIN_GROUP`) gets a "<org_id>:DBI Admin" group with both
  permissions in every organisation they belong to, so existing admins stay
  admins. The global group is left as it was and no longer grants anything.
  `TERNO_ORG_ADMIN_GROUP` is read only by this migration.
- `bootstrap_local` puts the admin group on the membership.

## Unreleased

- Fixed: Shopify webhooks sent to `/connectors/shopify/webhooks` (no trailing
  slash, which is how Shopify stores the URI) got a 403 instead of reaching the
  handler. The slashless path is now routed too.
- Shopify App Store install. `GET /connectors/shopify/install/` is the app URL:
  it verifies Shopify's query signature, a timestamp under one hour old and a
  `*.myshopify.com` shop, then sends the merchant straight to Shopify's consent
  screen, before any Terno sign-in (App Store requirement 2.3.2). The callback
  holds the token in the new `ShopifyPendingInstall` model (migration 0039) for
  30 minutes, bound to the browser by a cookie, and sends the merchant to sign
  in with `next=/connect?connector=shopify&shop=…&install=1`. That `/connect`
  checks admin rights as usual and attaches the store to the organisation. The
  merchant never types the store domain. `TERNO_SHOPIFY_INSTALL_RETURN_TO`
  optionally sets where they land afterwards (default `/`).
- `complete_authorization` now refuses an OAuth state with no organisation and
  no datasource, so no datasource can be created outside an organisation.
- `POST /connectors/shopify/webhooks/` takes signed Shopify webhooks; unsigned
  requests get a 401. `app/uninstalled` removes the store's tokens and any
  unclaimed install. `shop/redact` deletes the store's connections and any
  unclaimed install. `customers/redact` deletes the store's stored query
  results. `customers/data_request` is logged for manual follow-up.

## 1.0.1

- OAuth issuer moved to `https://mcp.terno.ai`. Client registration and token
  exchange are served there; authorization stays on `https://app.terno.ai`.
  Clients registered against the old issuer must register again and users must
  re-consent.
- Fixed: registration was refused for a client whose callback used a
  private-use URI scheme without a dot in the scheme, such as Cursor's
  `cursor://anysphere.cursor-mcp/oauth/callback`. One rejected entry failed the
  whole request, so the valid https and loopback callbacks sent alongside it
  were discarded too. Redirect URIs are now accepted on structure — a scheme
  plus a host — rather than on the shape of the scheme name.

## 0.1.39, 0.1.40 , 0.1.41 and 0.1.42

- New tool `connect_datasource`: returns a link to add a database in Terno
  instead of taking `connection_str` in chat. `add_datasource` and
  `validate_connection` are now withheld from every OAuth grant for the same
  reason — a credential must never pass through a conversation.
- Fixed: a demoted admin kept write access until reconnecting. Admin status is
  now re-checked on every call, not just at grant time.

## 0.1.38

Version bump only.

## 0.1.37

- Consent screen redesigned to match the Terno app: organisation, read/write
  access, and a notice when write will be withheld.

## 0.1.36

- Fixed: write access could never be granted. The check read the wrong group
  field, so `admin:write`/`admin:sync` were stripped from every token.

## 0.1.35

- Fixed: 0.1.34 could not be installed fresh (`mcp` dependency uncapped).
- Tools carry titles, behaviour annotations, and output schemas.
- Removed the stale `find_similar_examples` tool.

## 0.1.34

- Connections are now closed on every query-execution and validation path.

## 0.1.33

- `ScopedDataSourceFilter` restricts datasource visibility in the memory admin.

## Before 0.1.33

Not tracked here — see `git log`. Notable prior work: persistent scoped agent
memory (CRUD + versioning), memory import/export, and organisation-prompt
management (search, targeted edit, client support).
