import json
import logging
import re
from django.http import JsonResponse
from django.views.decorators.http import require_http_methods
from django.views.decorators.csrf import csrf_exempt

from terno_dbi.core.models import PromptExample
from terno_dbi.vector_store.utils import find_similar_examples, sync_prompt_example
from terno_dbi.llm.base import LLMFactory
from terno_dbi.services import memory as memory_service
from terno_dbi.core import models
from terno_dbi.services.query import (
    execute_native_sql,
    execute_paginated_query,
    export_native_sql_result,
    execute_streaming_query,
    execute_streaming_query_framed,
    ARROW_STREAM_CONTENT_TYPE,
)
from terno_dbi.services.shield import prepare_mdb, generate_native_sql, apply_max_rows
from terno_dbi.services.access import get_admin_config_object
from terno_dbi.services.resolver import resolve_datasource
from terno_dbi.decorators import require_service_auth
from terno_dbi.catalog.availability import offered_connectors
from terno_dbi.mcp.setup_link import connect_url
from django.contrib.auth.models import Group
from django.contrib.auth.models import User

logger = logging.getLogger(__name__)


def _resolve_roles(request):
    """The Django Groups that gate this request's table/column visibility AND
    row-level-security filters.
    """
    token = getattr(request, 'service_token', None)
    if token is not None:
        return token.groups.all()
    return Group.objects.none()


ORG_PROMPT_DEFAULT_LIMIT = 2000


@require_service_auth()
@require_http_methods(["GET"])
def get_org_prompt(request):
    """Return the org prompt (+ content_hash, the read-before-write token for
    edit_org_prompt/update_org_prompt).

    Paginated like a file read: `offset` (1-indexed line, default 1) and
    `limit` (max lines, default 2000). `content_hash` is always computed over
    the FULL org_prompt regardless of pagination, since it's the write token.
    """
    org = getattr(request, "token_organisation", None)
    if not org:
        return JsonResponse({"status": "error", "error": "org is required"}, status=400)

    try:
        offset = int(request.GET.get("offset", 1))
    except ValueError:
        return JsonResponse({"status": "error", "error": "offset must be an integer"}, status=400)
    try:
        limit = int(request.GET.get("limit", ORG_PROMPT_DEFAULT_LIMIT))
    except ValueError:
        return JsonResponse({"status": "error", "error": "limit must be an integer"}, status=400)
    if offset < 1:
        return JsonResponse({"status": "error", "error": "offset must be >= 1"}, status=400)
    if limit < 1:
        return JsonResponse({"status": "error", "error": "limit must be >= 1"}, status=400)

    lines = (org.org_prompt or "").splitlines()
    start = offset - 1
    page = lines[start:start + limit]
    has_more = start + limit < len(lines)

    resp = {
        "status": "success",
        "org_prompt": "\n".join(page),
        "content_hash": org.org_prompt_hash,
        "offset": offset,
        "returned_lines": len(page),
        "has_more": has_more,
    }
    if has_more:
        resp["next_offset"] = offset + len(page)
    return JsonResponse(resp)


@require_service_auth()
@require_http_methods(["GET"])
def grep_org_prompt(request):
    """Regex-search the org prompt's own text; returns matching lines (1-indexed)."""
    org = getattr(request, "token_organisation", None)
    if not org:
        return JsonResponse({"status": "error", "error": "org is required"}, status=400)

    pattern = request.GET.get("pattern")
    if not pattern:
        return JsonResponse({"status": "error", "error": "pattern is required"}, status=400)

    try:
        regex = re.compile(pattern, re.IGNORECASE)
    except re.error as e:
        return JsonResponse({"status": "error", "error": f"Invalid regex: {e}"}, status=400)

    matches = [
        {"line": i, "text": line}
        for i, line in enumerate((org.org_prompt or "").splitlines(), start=1)
        if regex.search(line)
    ]
    return JsonResponse({"status": "success", "matches": matches, "count": len(matches)})


@require_service_auth()
@require_http_methods(["GET"])
def list_datasources(request):
    """Connected datasources, plus what this organisation could connect.

    Returning both is what lets an agent offer a source nobody has set up yet
    rather than being unable to mention it. `connected` keeps the exact shape it
    had before this became a union, so existing callers are unaffected.
    """
    datasources = request.allowed_datasources.select_related('catalog')
    org_subdomain = getattr(
        getattr(request, 'token_organisation', None), 'subdomain', None,
    )

    connected = []
    for ds in datasources:
        if ds.is_api and ds.auth_status != models.DataSource.AuthStatus.CONNECTED:
            continue
        entry = {
            'id': ds.id,
            'name': ds.display_name,
            'type': ds.type,
            'description': ds.description,
            'is_erp': ds.is_erp,
            'dialect_name': ds.dialect_name,
            'dialect_version': ds.dialect_version,
            'family': ds.family,
            'auth_status': ds.auth_status,
            'is_api': ds.is_api,
        }
        if ds.catalog_id:
            entry['key'] = ds.catalog.key
        # Only surfaced when action is needed, so a healthy list stays terse.
        if ds.needs_reconnect:
            entry['reconnect_url'] = connect_url(
                org_subdomain, ds.catalog,
            ) if ds.catalog_id else None
            if ds.auth_error:
                entry['auth_error'] = ds.auth_error
        connected.append(entry)

    available = _available_connectors(datasources, org_subdomain)

    return JsonResponse({
        "status": "success",
        "datasources": connected,
        "count": len(connected),
        "available": available,
        "available_count": len(available),
        "notes": _datasource_notes(connected, available),
    })


def _available_connectors(datasources, org_subdomain):
    """Enabled catalog entries this organisation has not connected.

    A database already connected once is still offered — an organisation may
    legitimately hold several Postgres connections. An API source is offered
    only until it is connected, because a second connection to the same provider
    means re-authorising, which is the reconnect path rather than this one.
    """
    connected_api_keys = {
        ds.catalog.key for ds in datasources
        if ds.catalog_id and ds.catalog.is_api
        and ds.auth_status == models.DataSource.AuthStatus.CONNECTED
    }

    entries = []
    for catalog in offered_connectors():
        if catalog.key in connected_api_keys:
            continue
        entry = {
            'key': catalog.key,
            'display_name': catalog.name,
            'description': catalog.summary,
            'provider': catalog.provider,
            'category': catalog.category,
            'family': catalog.family,
            'auth_type': catalog.auth_type,
            'auth_status': models.DataSource.AuthStatus.NOT_AUTHENTICATED,
        }
        if catalog.icon_url:
            entry['icon_url'] = catalog.icon_url
        if catalog.most_popular:
            entry['most_popular'] = True
        if catalog.scopes_label:
            entry['scopes_label'] = catalog.scopes_label
        url = connect_url(org_subdomain, catalog)
        if url:
            entry['connect_url'] = url
        entries.append(entry)
    return entries


def _datasource_notes(connected, available):
    """Per-response steering.

    Cheaper than server `instructions`, which clients truncate at ~2k
    characters, and cheaper than tool descriptions, which are always in context.
    These cost nothing until this tool is actually called.
    """
    notes = []
    if available:
        notes.append(
            "Entries under `available` are not connected yet. Show the user "
            "`connect_url` as a clickable link and continue once they confirm. "
            "Never ask for a password or connection string in this "
            "conversation."
        )
    if any(e.get('reconnect_url') for e in connected):
        notes.append(
            "One or more datasources need reconnecting. Give the user the "
            "`reconnect_url` rather than retrying the query."
        )
    if any(e.get('family') == 'api' for e in connected):
        notes.append(
            "For `family: api` sources use data_query, not execute_query. Call "
            "list_datasources with a `datasource` argument first to see its "
            "report types and their required settings."
        )
    return notes


def _connector_status(ds) -> str:
    """The connection state a connector card shows for this organisation."""
    if ds is None:
        return "not_connected"
    if getattr(ds, "needs_reconnect", False):
        return "needs_reconnect"
    return "connected"


@require_service_auth()
@require_http_methods(["GET"])
def list_connectors(request):
    """Every connector this organisation can use, with a one-click connect link.

    The catalogue an agent needs to *recommend* a source: each entry carries its
    connection `status`, its `auth_type` (`oauth` -> the link opens the
    provider's consent screen; `manual` -> it opens a secure credentials form),
    and a `connect_url`. The single `/connect?connector=<key>` endpoint dispatches
    on auth_type, so the same link works for OAuth and manual connectors and for
    both first connections and reconnects. Credentials are never collected in the
    conversation.

    `can_connect` reflects whether the caller may complete a connection
    (org-admin, `admin:write`). When false, the agent should still show the
    options but tell the user to ask an admin.
    """
    org = getattr(request, "token_organisation", None)
    org_subdomain = getattr(org, "subdomain", None)
    token = getattr(request, "service_token", None)
    can_connect = bool(token and token.has_scope("admin:write"))

    # One row per connector for this org, preferring a connected instance.
    ds_by_key = {}
    if org is not None:
        for ds in (models.DataSource.objects
                   .filter(organisation=org, catalog__isnull=False)
                   .select_related("catalog")):
            key = ds.catalog.key
            prev = ds_by_key.get(key)
            if prev is None or ds.auth_status == models.DataSource.AuthStatus.CONNECTED:
                ds_by_key[key] = ds

    connectors = []
    for catalog in offered_connectors():
        ds = ds_by_key.get(catalog.key)
        entry = {
            "key": catalog.key,
            "name": catalog.name,
            "description": catalog.summary,
            "provider": catalog.provider,
            "category": catalog.category,
            "family": catalog.family,          # 'database' | 'api'
            "auth_type": catalog.auth_type,    # 'oauth' | 'manual'
            "status": _connector_status(ds),
        }
        if ds is not None:
            entry["datasource_id"] = ds.id
        url = connect_url(org_subdomain, catalog)
        if url:
            entry["connect_url"] = url
        if catalog.icon_url:
            entry["icon_url"] = catalog.icon_url
        if catalog.most_popular:
            entry["most_popular"] = True
        if catalog.scopes_label:
            entry["scopes_label"] = catalog.scopes_label
        connectors.append(entry)

    notes = [
        "Recommend connectors relevant to the user's goal and show each "
        "`connect_url` as a clickable Markdown link. auth_type 'oauth' opens the "
        "provider's consent screen (one click); 'manual' opens a secure "
        "credentials form — never ask for a password or connection string here.",
    ]
    if not can_connect:
        notes.append(
            "can_connect is false: you may show the options, but tell the user "
            "an organisation admin must complete the connection."
        )

    return JsonResponse({
        "status": "success",
        "connectors": connectors,
        "count": len(connectors),
        "can_connect": can_connect,
        "notes": notes,
    })


@require_service_auth()
@require_http_methods(["GET"])
def list_tables(request, datasource_identifier):
    ds = request.resolved_datasource
    logger.debug("List tables requested: datasource='%s'", ds.display_name)

    roles = _resolve_roles(request)

    tables, columns = get_admin_config_object(ds, roles)

    tables_list = []
    for table in tables:
        tables_list.append({
            'id': table.id,
            'name': table.public_name,
            'description': table.description or "",
            'estimated_row_count': table.estimated_row_count
        })

    table_data = []
    for table in tables:
        table_columns = columns.filter(table_id=table.id)
        column_data = list(table_columns.values('public_name', 'data_type'))
        table_data.append({
            'table_name': table.public_name,
            'table_description': table.description,
            'column_data': column_data
        })

    return JsonResponse({
        'status': 'success',
        'tables': tables_list,
        'table_data': table_data,

    })


@require_service_auth()
@require_http_methods(["GET"])
def list_table_columns(request, datasource_identifier, table_identifier):
    ds = request.resolved_datasource

    try:
        table = models.Table.objects.get(id=int(table_identifier), data_source=ds)
    except (ValueError, models.Table.DoesNotExist):
        try:
            table = models.Table.objects.get(public_name=table_identifier, data_source=ds)
        except models.Table.DoesNotExist:
            return JsonResponse({
                "status": "error",
                "error": f"Table '{table_identifier}' not found"
            }, status=404)

    # Enforce column visibility
    roles = _resolve_roles(request)
    _, allowed_columns = get_admin_config_object(ds, roles)
    columns = allowed_columns.filter(table=table)

    return JsonResponse({
        "status": "success",
        "table_id": table.id,
        "table_name": table.public_name,
        "columns": [
            {
                'id': c.id,
                'name': c.public_name,
                'data_type': c.data_type,
                'description': c.description or "",
                'primary_key': c.primary_key,
            }
            for c in columns
        ]
    })



@require_service_auth()
@require_http_methods(["GET"])
def list_foreign_keys(request, datasource_identifier):
    ds = request.resolved_datasource
    logger.debug("List foreign keys requested: datasource='%s'", ds.display_name)

    fks = models.ForeignKey.objects.filter(
        constrained_table__data_source=ds
    ).select_related('constrained_table', 'referred_table')

    fk_data = []
    for fk in fks:
        fk_data.append({
            "id": fk.id,
            "constrained_table": fk.constrained_table.public_name,
            "constrained_column": fk.constrained_columns.public_name if fk.constrained_columns else None,
            "referred_table": fk.referred_table.public_name,
            "referred_column": fk.referred_columns.public_name if fk.referred_columns else None,
        })

    return JsonResponse({
        "status": "success",
        "datasource_id": datasource_identifier,
        "foreign_keys": fk_data
    })


@require_service_auth()
@require_http_methods(["GET"])
def get_sample_data(request, table_id):
    table = request.resolved_table
    ds = table.data_source
    logger.info("Sample data requested: table='%s', datasource='%s'", table.public_name, ds.display_name)

    try:
        rows = int(request.GET.get("rows", 10))
        rows = min(rows, 100)
    except ValueError:
        rows = 10

    sql = f"SELECT * FROM {table.name} LIMIT {rows}"

    try:
        result = execute_native_sql(ds, sql, page=1, per_page=rows)

        if result.get("status") == "error":
            return JsonResponse({
                "status": "error",
                "error": result.get("error", "Query failed")
            }, status=500)

        table_data = result.get("table_data", {})
        return JsonResponse({
            "status": "success",
            "table_id": table_id,
            "columns": table_data.get("columns", []),
            "data": table_data.get("data", [])
        })
    except Exception as e:
        logger.exception(f"Sample data error: {e}")
        return JsonResponse({
            "status": "error",
            "error": str(e)
        }, status=500)



@csrf_exempt
@require_service_auth()
@require_http_methods(["POST"])
def execute_query(request, datasource_identifier=None):
    try:
        body = json.loads(request.body)

        if datasource_identifier and hasattr(request, 'resolved_datasource'):
            ds = request.resolved_datasource
        else:
            ds_identifier = body.get("datasource") or body.get("datasourceId")
            if not ds_identifier:
                return JsonResponse({
                    "status": "error",
                    "error": "Datasource name or ID required"
                }, status=400)

            try:
                ds = resolve_datasource(ds_identifier)

                if not request.allowed_datasources.filter(id=ds.id).exists():
                    return JsonResponse({
                        "status": "error",
                        "error": "Access denied to datasource"
                    }, status=403)
            except Exception as e:
                return JsonResponse({
                    "status": "error",
                    "error": str(e)
                }, status=404)

        sql = body.get("sql")
        if not sql:
            return JsonResponse({
                "status": "error",
                "error": "Missing 'sql' in request body"
            }, status=400)

        max_rows = body.get("max_rows")

        roles = _resolve_roles(request)

        mDb = prepare_mdb(ds, roles)
        logger.info("Execute query: datasource='%s'", ds.display_name)
        transform_result = generate_native_sql(mDb, sql, ds.dialect_name)

        if transform_result.get('status') == 'error':
            return JsonResponse({
                "status": "error",
                "error": transform_result.get('error', 'SQL transformation failed')
            }, status=400)

        native_sql = transform_result.get('native_sql', sql)
        logger.debug("Resolved Native SQL: %s", native_sql)

        result = execute_paginated_query(
            datasource=ds,
            native_sql=native_sql,
            max_rows=max_rows,
        )
        return JsonResponse(result)

    except json.JSONDecodeError:
        return JsonResponse({
            "status": "error",
            "error": "Invalid JSON in request body"
        }, status=400)
    except Exception as e:
        logger.exception(f"Query execution error: {e}")
        return JsonResponse({
            "status": "error",
            "error": str(e)
        }, status=500)


@csrf_exempt
@require_service_auth()
@require_http_methods(["POST"])
def stream_query(request, datasource_identifier=None):
    """Stream query results using SQLAlchemy server-side cursors.
    """
    try:
        body = json.loads(request.body)

        if datasource_identifier and hasattr(request, 'resolved_datasource'):
            ds = request.resolved_datasource
        else:
            ds_identifier = body.get("datasource") or body.get("datasourceId")
            if not ds_identifier:
                return JsonResponse({
                    "status": "error",
                    "error": "Datasource name or ID required"
                }, status=400)

            try:
                ds = resolve_datasource(ds_identifier)

                if not request.allowed_datasources.filter(id=ds.id).exists():
                    return JsonResponse({
                        "status": "error",
                        "error": "Access denied to datasource"
                    }, status=403)
            except Exception as e:
                return JsonResponse({
                    "status": "error",
                    "error": str(e)
                }, status=404)

        sql = body.get("sql")
        if not sql:
            return JsonResponse({
                "status": "error",
                "error": "Missing 'sql' in request body"
            }, status=400)

        roles = _resolve_roles(request)

        max_rows = body.get("max_rows")
        if max_rows is not None and isinstance(max_rows, int):
            sql = apply_max_rows(sql, max_rows, ds.dialect_name)

        mDb = prepare_mdb(ds, roles)
        logger.info("Stream query: datasource='%s'", ds.display_name)
        transform_result = generate_native_sql(mDb, sql, ds.dialect_name)

        if transform_result.get('status') == 'error':
            return JsonResponse({
                "status": "error",
                "error": transform_result.get('error', 'SQL transformation failed')
            }, status=400)

        native_sql = transform_result.get('native_sql', sql)
        logger.debug("Stream SQL: %s", native_sql)

        from django.http import StreamingHttpResponse
        if ARROW_STREAM_CONTENT_TYPE in request.headers.get("Accept", ""):
            return StreamingHttpResponse(
                execute_streaming_query_framed(ds, native_sql),
                content_type=ARROW_STREAM_CONTENT_TYPE
            )
        response = StreamingHttpResponse(
            execute_streaming_query(ds, native_sql),
            content_type='application/x-ndjson'
        )
        return response

    except json.JSONDecodeError:
        return JsonResponse({
            "status": "error",
            "error": "Invalid JSON in request body"
        }, status=400)
    except Exception as e:
        logger.exception(f"Stream query error: {e}")
        return JsonResponse({
            "status": "error",
            "error": str(e)
        }, status=500)


@csrf_exempt
@require_service_auth()
@require_http_methods(["POST"])
def export_query(request, datasource_identifier=None):
    try:
        body = json.loads(request.body)

        if datasource_identifier and hasattr(request, 'resolved_datasource'):
            ds = request.resolved_datasource
        else:
            ds_identifier = body.get("datasource") or body.get("datasourceId")
            if not ds_identifier:
                return JsonResponse({
                    "status": "error",
                    "error": "Datasource name or ID required"
                }, status=400)

            try:
                ds = resolve_datasource(ds_identifier)
                if not request.allowed_datasources.filter(id=ds.id).exists():
                    return JsonResponse({
                        "status": "error",
                        "error": "Access denied to datasource"
                    }, status=403)
            except Exception as e:
                return JsonResponse({
                    "status": "error",
                    "error": str(e)
                }, status=404)

        sql = body.get("sql")
        if not sql:
            return JsonResponse({
                "status": "error",
                "error": "Missing 'sql' in request body"
            }, status=400)
        roles = _resolve_roles(request)

        mDb = prepare_mdb(ds, roles)
        transform_result = generate_native_sql(mDb, sql, ds.dialect_name)

        if transform_result.get('status') == 'error':
            return JsonResponse({
                "status": "error",
                "error": transform_result.get('error', 'SQL transformation failed')
            }, status=400)

        native_sql = transform_result.get('native_sql', sql)
        logger.info("Export query: datasource='%s'", ds.display_name)
        return export_native_sql_result(ds, native_sql)

    except json.JSONDecodeError:
        return JsonResponse({
            "status": "error",
            "error": "Invalid JSON in request body"
        }, status=400)
    except Exception as e:
        logger.exception(f"Export error: {e}")
        return JsonResponse({
            "status": "error",
            "error": str(e)
        }, status=500)

@csrf_exempt
@require_service_auth()
@require_http_methods(["POST"])
def get_similar_examples_for_agent(request):
    try:
        body = json.loads(request.body)

        org_id = body.get("org_id")
        if not org_id and getattr(request, 'token_organisation', None):
            org_id = request.token_organisation.id

        query = body.get("query", "")
        threshold = body.get("threshold", 0.85)
        limit = body.get("limit", 3)

        if not org_id:
            return JsonResponse({"status": "error", "error": "org_id is required"}, status=400)

        try:
            org = models.CoreOrganisation.objects.get(id=org_id)
        except models.CoreOrganisation.DoesNotExist:
            return JsonResponse({"status": "error", "error": "Organisation not found"}, status=404)

        llm = LLMFactory.create_llm(org)
        embedding = llm.generate_vector(query)

        similar = find_similar_examples(
            embedding=embedding,
            org_id=org_id,
            user_id=body.get("user_id"),
            threshold=threshold,
            limit=limit
        )

        return JsonResponse({
            "status": "success",
            "examples": similar
        })
    except json.JSONDecodeError:
        return JsonResponse({"status": "error", "error": "Invalid JSON"}, status=400)
    except Exception as e:
        logger.exception("Error finding similar examples")
        return JsonResponse({"status": "error", "error": str(e)}, status=500)


@csrf_exempt
@require_service_auth()
@require_http_methods(["POST"])
def add_prompt_example(request):
    try:
        body = json.loads(request.body)

        org_id = body.get("org_id")
        if not org_id and getattr(request, 'token_organisation', None):
            org_id = request.token_organisation.id

        key = body.get("key", "")
        value = body.get("value", "")
        user_id = body.get("user_id")
        is_shared = body.get("is_shared", False)

        if not org_id:
            return JsonResponse({"status": "error", "error": "org_id is required"}, status=400)

        try:
            org = models.CoreOrganisation.objects.get(id=org_id)
        except models.CoreOrganisation.DoesNotExist:
            return JsonResponse({"status": "error", "error": "Organisation not found"}, status=404)

        create_kwargs = {
            "organisation": org,
            "key": key,
            "value": value,
            "is_shared": is_shared,
        }
        if user_id:
            try:
                create_kwargs["created_by"] = User.objects.get(id=user_id)
            except User.DoesNotExist:
                pass

        example = PromptExample.objects.create(**create_kwargs)

        sync_prompt_example(example)

        return JsonResponse({
            "status": "success",
            "example": {
                "id": example.id,
                "key": example.key,
                "value": example.value
            }
        })
    except json.JSONDecodeError:
        return JsonResponse({"status": "error", "error": "Invalid JSON"}, status=400)
    except Exception as e:
        logger.exception("Error adding prompt example")
        return JsonResponse({"status": "error", "error": str(e)}, status=500)


def _memory_org_id(request):
    """Org for a memory op — strictly the token's own organisation."""
    org = getattr(request, "token_organisation", None)
    return org.id if org else None


def _memory_user_id(request):
    """Acting user for a memory op — strictly the token's own bound identity.
    """
    token = getattr(request, "service_token", None)
    return token.created_for_id if token else None


def _memory_store(body):
    """Normalise the requested store; default to private 'user'."""
    store = (body.get("store") or "user").strip().lower()
    return store if store in ("user", "org") else "user"


def _memory_error_response(exc):
    """Map a memory service exception to a JSON error + status code."""
    from terno_dbi.services.memory import (
        MemoryNotFound, MemoryConflict, MemoryNotUnique, MemoryNoMatch,
        MemoryPermission, MemoryInvalid,
    )
    if isinstance(exc, MemoryNotFound):
        return JsonResponse({"status": "error", "error": str(exc)}, status=404)
    if isinstance(exc, MemoryConflict):
        return JsonResponse({"status": "error", "error": str(exc)}, status=409)
    if isinstance(exc, MemoryPermission):
        return JsonResponse({"status": "error", "error": str(exc)}, status=403)
    if isinstance(exc, (MemoryNotUnique, MemoryNoMatch, MemoryInvalid)):
        return JsonResponse({"status": "error", "error": str(exc)}, status=400)
    logger.exception("Memory operation failed")
    return JsonResponse({"status": "error", "error": str(exc)}, status=500)


def _check_write_perms(request, store, user_id):
    """Return an error JsonResponse if the caller may not write this store, else None.

    org store is gated by the same 'admin:write' scope convention every other
    admin-only view in this codebase uses (ServiceToken.has_scope) — not a
    hand-rolled token_type check — so it honours both scope grants and the
    token_type fallback consistently.
    """
    if store == "org":
        token = getattr(request, "service_token", None)
        if not (token and token.has_scope("admin:write")):
            return JsonResponse(
                {"status": "error",
                 "error": "Writing org-shared memory requires a token with "
                          "'admin:write' scope. Use store='user' for personal memory."},
                status=403,
            )
    else:  # user store
        if not user_id:
            return JsonResponse(
                {"status": "error",
                 "error": "This token is not bound to a user, so it cannot write "
                          "user-store (private) memory. Re-issue it with "
                          "`--user <username>`, or use store='org' with an "
                          "admin:write-scoped token."},
                status=400,
            )
    return None


@require_service_auth()
@require_http_methods(["GET"])
def list_memories(request):
    """Return the memory index (name/description/type/scope, no bodies)."""
    org_id = _memory_org_id(request)
    if not org_id:
        return JsonResponse({"status": "error", "error": "org_id is required"}, status=400)

    ds_id = request.GET.get("datasource_id")
    ds_id = int(ds_id) if ds_id else None
    user_id = _memory_user_id(request)

    memories = memory_service.list_memories(
        organisation_id=org_id, user_id=user_id, data_source_id=ds_id,
    )
    resp = {"status": "success", "memories": memories, "count": len(memories)}
    if request.GET.get("render") in ("1", "true", "yes"):
        resp["index"] = memory_service.render_index(memories)
    return JsonResponse(resp)


@require_service_auth()
@require_http_methods(["GET"])
def get_memory(request, name):
    """Return the full content (+ content_hash) of one memory by name."""
    org_id = _memory_org_id(request)
    if not org_id:
        return JsonResponse({"status": "error", "error": "org_id is required"}, status=400)

    ds_id = request.GET.get("datasource_id")
    ds_id = int(ds_id) if ds_id else None
    user_id = _memory_user_id(request)

    try:
        mem = memory_service.read_memory(
            organisation_id=org_id, user_id=user_id, name=name, data_source_id=ds_id,
        )
    except Exception as e:
        return _memory_error_response(e)

    return JsonResponse({"status": "success", "memory": memory_service.serialize(mem)})


@require_service_auth()
@require_http_methods(["GET"])
def grep_memory(request):
    """Regex-search memory bodies; returns matching index rows (no bodies)."""
    org_id = _memory_org_id(request)
    if not org_id:
        return JsonResponse({"status": "error", "error": "org_id is required"}, status=400)

    pattern = request.GET.get("pattern")
    if not pattern:
        return JsonResponse({"status": "error", "error": "pattern is required"}, status=400)

    ds_id = request.GET.get("datasource_id")
    ds_id = int(ds_id) if ds_id else None
    user_id = _memory_user_id(request)

    try:
        matches = memory_service.grep_memory(
            organisation_id=org_id, user_id=user_id, pattern=pattern, data_source_id=ds_id,
        )
    except Exception as e:
        return _memory_error_response(e)
    return JsonResponse({"status": "success", "matches": matches, "count": len(matches)})


#
# @require_service_auth()
# @require_http_methods(["GET"])
# def get_datasource_context(request, datasource_identifier):
#     """Bundle schema metadata AND the memory index for one datasource.
#
#     The "complete package" call: an agent gets the tables/columns it can see
#     plus the memory index (global + this datasource) in one response. Full
#     memory bodies are fetched lazily via get_memory.
#     """
#     ds = request.resolved_datasource
#     org_id = _memory_org_id(request)
#     user_id = _memory_user_id(request)
#
#     roles = _resolve_roles(request)
#     tables, columns = get_admin_config_object(ds, roles)
#
#     table_data = []
#     for table in tables:
#         table_columns = columns.filter(table_id=table.id)
#         table_data.append({
#             "table_name": table.public_name,
#             "table_description": table.description or "",
#             "estimated_row_count": table.estimated_row_count,
#             "columns": list(table_columns.values("public_name", "data_type", "description")),
#         })
#
#     memories = []
#     if org_id:
#         memories = memory_service.list_memories(
#             organisation_id=org_id, user_id=user_id, data_source_id=ds.id,
#         )
#
#     return JsonResponse({
#         "status": "success",
#         "datasource": {"id": ds.id, "name": ds.display_name, "description": ds.description},
#         "schema": table_data,
#         "memory_index": memories,
#         "memory_note": (
#             "memory_index shows one line per fact. Call get_memory(name=...) for "
#             "the full content of any entry that looks relevant before relying on it."
#         ),
#     })


def _written_memory(mem):
    return {"name": mem.name, "store": mem.store, "datasource_id": mem.data_source_id,
            "path": memory_service.node_path(mem.node), "kind": mem.kind,
            "content_hash": mem.content_hash}


def _node_after_write(org_id, user_id, mem):
    text, _ = memory_service.open_node(
        org_id, user_id, mem.data_source_id, memory_service.node_path(mem.node))
    return text


def _optional_int(value):
    return int(value) if value not in (None, "") else None


def _json_body(request):
    try:
        return json.loads(request.body or b"{}"), None
    except json.JSONDecodeError:
        return None, JsonResponse({"status": "error", "error": "Invalid JSON"}, status=400)


@require_service_auth()
@require_http_methods(["GET"])
def memory_tree(request):
    org_id = _memory_org_id(request)
    if not org_id:
        return JsonResponse({"status": "error", "error": "org_id is required"}, status=400)
    ds_id = _optional_int(request.GET.get("datasource_id"))
    tree = memory_service.render_tree(
        org_id, _memory_user_id(request), data_source_id=ds_id, all_scopes=ds_id is None)
    return JsonResponse({"status": "success", "tree": tree})


@require_service_auth()
@require_http_methods(["GET"])
def open_memory_node(request):
    org_id = _memory_org_id(request)
    if not org_id:
        return JsonResponse({"status": "error", "error": "org_id is required"}, status=400)
    try:
        text, node_hash = memory_service.open_node(
            org_id, _memory_user_id(request),
            _optional_int(request.GET.get("datasource_id")), request.GET.get("path", ""))
    except Exception as e:
        return _memory_error_response(e)
    return JsonResponse({"status": "success", "node": text, "node_hash": node_hash})


def _node_write(request, op):
    body, err = _json_body(request)
    if err:
        return err
    org_id = _memory_org_id(request)
    if not org_id:
        return JsonResponse({"status": "error", "error": "org_id is required"}, status=400)
    user_id = _memory_user_id(request)
    perm_err = _check_write_perms(request, "org", user_id)
    if perm_err:
        return perm_err
    ds_id = _optional_int(body.get("datasource_id"))
    try:
        node = op(org_id, ds_id, user_id, body)
    except Exception as e:
        return _memory_error_response(e)
    resp = {"status": "success"}
    if node is not None:
        text, node_hash = memory_service.open_node(org_id, user_id, ds_id, node.path)
        resp.update({"path": node.path, "node": text, "node_hash": node_hash})
    return JsonResponse(resp)


@csrf_exempt
@require_service_auth()
@require_http_methods(["POST"])
def create_memory_node(request):
    return _node_write(request, lambda org, ds, user, b: memory_service.create_node(
        org, ds, b.get("path"), b.get("description", ""), b.get("summary", ""), user))


@csrf_exempt
@require_service_auth()
@require_http_methods(["POST"])
def edit_memory_node(request):
    return _node_write(request, lambda org, ds, user, b: memory_service.edit_node(
        org, ds, b.get("path", ""), user, description=b.get("description"),
        summary=b.get("summary"), expected_hash=b.get("expected_hash")))


@csrf_exempt
@require_service_auth()
@require_http_methods(["POST"])
def move_memory_node(request):
    return _node_write(request, lambda org, ds, user, b: memory_service.move_node(
        org, ds, b.get("path"), b.get("new_parent_path", ""), user,
        new_slug=b.get("new_slug")))


@csrf_exempt
@require_service_auth()
@require_http_methods(["POST"])
def delete_memory_node(request):
    def op(org, ds, user, b):
        memory_service.delete_node(org, ds, b.get("path"), user)
    return _node_write(request, op)


@csrf_exempt
@require_service_auth()
@require_http_methods(["POST"])
def save_memory(request):
    """Create or fully replace a memory (upsert by scope+name).

    Replacing an existing memory requires expected_hash (read-before-write).
    """
    try:
        body = json.loads(request.body)
    except json.JSONDecodeError:
        return JsonResponse({"status": "error", "error": "Invalid JSON"}, status=400)

    org_id = _memory_org_id(request)
    if not org_id:
        return JsonResponse({"status": "error", "error": "org_id is required"}, status=400)

    name = (body.get("name") or "").strip()
    if not name:
        return JsonResponse({"status": "error", "error": "name is required"}, status=400)

    store = _memory_store(body)
    user_id = _memory_user_id(request)
    perm_err = _check_write_perms(request, store, user_id)
    if perm_err:
        return perm_err

    try:
        mem, action = memory_service.write_memory(
            organisation_id=org_id,
            name=name,
            description=body.get("description", ""),
            memory_type=body.get("memory_type"),
            content=body.get("content", ""),
            store=store,
            created_by_id=user_id,
            data_source_id=body.get("datasource_id"),
            expected_hash=body.get("expected_hash"),
            path=body.get("path"),
            kind=body.get("kind"),
        )
    except Exception as e:
        return _memory_error_response(e)

    return JsonResponse({
        "status": "success",
        "action": action,
        "memory": _written_memory(mem),
        "node": _node_after_write(org_id, user_id, mem),
    })


@csrf_exempt
@require_service_auth()
@require_http_methods(["POST"])
def edit_memory(request, name):
    """Exact string replacement inside an existing memory (read-before-write)."""
    try:
        body = json.loads(request.body)
    except json.JSONDecodeError:
        return JsonResponse({"status": "error", "error": "Invalid JSON"}, status=400)

    org_id = _memory_org_id(request)
    if not org_id:
        return JsonResponse({"status": "error", "error": "org_id is required"}, status=400)

    old_string = body.get("old_string") or None
    new_string = body.get("new_string")
    moving = body.get("path") is not None or body.get("kind") is not None
    if old_string is None and not moving:
        return JsonResponse({"status": "error", "error": "old_string is required"}, status=400)
    if old_string is not None and new_string is None:
        return JsonResponse({"status": "error", "error": "new_string is required"}, status=400)

    store = _memory_store(body)
    user_id = _memory_user_id(request)
    perm_err = _check_write_perms(request, store, user_id)
    if perm_err:
        return perm_err

    try:
        mem = memory_service.edit_memory(
            organisation_id=org_id,
            name=name,
            old_string=old_string,
            new_string=new_string,
            store=store,
            created_by_id=user_id,
            expected_hash=body.get("expected_hash"),
            replace_all=bool(body.get("replace_all", False)),
            data_source_id=body.get("datasource_id"),
            path=body.get("path"),
            kind=body.get("kind"),
        )
    except Exception as e:
        return _memory_error_response(e)

    return JsonResponse({
        "status": "success",
        "memory": _written_memory(mem),
        "node": _node_after_write(org_id, user_id, mem),
    })


@csrf_exempt
@require_service_auth()
@require_http_methods(["DELETE", "POST"])
def delete_memory(request, name):
    """Delete a memory by name within the acting scope."""
    body = {}
    if request.body:
        try:
            body = json.loads(request.body)
        except json.JSONDecodeError:
            body = {}

    org_id = _memory_org_id(request)
    if not org_id:
        return JsonResponse({"status": "error", "error": "org_id is required"}, status=400)

    store = _memory_store(body)
    user_id = _memory_user_id(request)
    perm_err = _check_write_perms(request, store, user_id)
    if perm_err:
        return perm_err

    removed = memory_service.delete_memory(
        organisation_id=org_id,
        name=name,
        store=store,
        created_by_id=user_id,
        data_source_id=body.get("datasource_id"),
    )
    if not removed:
        return JsonResponse({"status": "error", "error": f"No memory named '{name}'."}, status=404)
    return JsonResponse({"status": "success", "removed": removed})
