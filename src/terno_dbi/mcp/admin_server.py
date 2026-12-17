import os
import sys
import json
import asyncio
import logging
from terno_dbi import __version__
from typing import Any, Dict, List
from mcp.server import Server
from mcp.server.stdio import stdio_server
from mcp.types import Tool, TextContent
from terno_dbi.mcp.context import client, describe_backend
from terno_dbi.mcp.instructions import ADMIN_INSTRUCTIONS
from terno_dbi.mcp.profiles import current_profile
from terno_dbi.mcp.surface import GUIDE_TOOL, handle_guide, register_surface
from terno_dbi.mcp.tool_meta import (
    apply_tool_meta,
    as_error_result,
    as_tool_result,
    dispatch_in_worker,
)


logger = logging.getLogger(__name__)

server = Server(
    "ternodbi-admin",
    version=__version__,
    instructions=ADMIN_INSTRUCTIONS,
)

register_surface(server)


_PATH_ARG = {
    "type": "string",
    "description": "Node to put it in: '' (datasource root), a domain like 'sales', or "
                   "a sub-domain like 'sales/secondary'. The node must exist. Omit to keep the current one",
}
_KIND_ARG = {
    "type": "string",
    "enum": ["rule", "metric", "fact", "procedure", "example", "preference", "reference"],
    "description": "rule = applies to every question under its node; every other kind "
                   "applies only to itself (default: fact)",
}


def _node_tools() -> List[Tool]:
    ds = {"type": "integer", "description": "The datasource whose tree this is. Omit for the global tree"}
    path = {"type": "string", "description": "Node path: a domain like 'sales' or a sub-domain like 'sales/secondary'"}
    return [
        Tool(
            name="create_memory_node",
            description=(
                "Create a domain ('sales') or sub-domain ('sales/secondary') in a "
                "datasource's memory tree. Org-shared, admin only. Create one only when "
                "at least 2 memories will live in it."
            ),
            inputSchema={"type": "object", "properties": {
                "path": path,
                "description": {"type": "string", "description": "One line: what this node covers"},
                "summary": {"type": "string", "description": "What it covers, which tables to start from, when to open it. Never list its memories"},
                "datasource_id": ds,
            }, "required": ["path", "description"]},
        ),
        Tool(
            name="edit_memory_node",
            description=(
                "Change a node's description and/or summary. path='' is the datasource "
                "overview. Pass the node_hash from open_memory_node as expected_hash."
            ),
            inputSchema={"type": "object", "properties": {
                "path": {"type": "string", "description": "'' for the datasource overview, or a node path"},
                "description": {"type": "string"},
                "summary": {"type": "string"},
                "expected_hash": {"type": "string", "description": "node_hash from open_memory_node"},
                "datasource_id": ds,
            }, "required": ["path"]},
        ),
        Tool(
            name="move_memory_node",
            description="Move and/or rename a node. Its memories and sub-nodes move with it.",
            inputSchema={"type": "object", "properties": {
                "path": path,
                "new_parent_path": {"type": "string", "description": "'' to make it a domain, or a domain to make it a sub-domain"},
                "new_slug": {"type": "string", "description": "Optional new name for the node"},
                "datasource_id": ds,
            }, "required": ["path", "new_parent_path"]},
        ),
        Tool(
            name="delete_memory_node",
            description="Delete an empty node. Move or delete its memories and sub-nodes first.",
            inputSchema={"type": "object", "properties": {"path": path, "datasource_id": ds},
                         "required": ["path"]},
        ),
    ]


def _with_memory_hierarchy(tools: List[Tool]) -> List[Tool]:
    for tool in tools:
        if tool.name in ("save_memory", "edit_memory"):
            tool.inputSchema["properties"].update({"path": _PATH_ARG, "kind": _KIND_ARG})
        if tool.name == "edit_memory":
            tool.inputSchema["required"] = ["name", "expected_hash"]
            tool.description += " To only move it or change its kind, omit old_string and new_string."
    return tools + _node_tools()


def own_tools() -> List[Tool]:
    """This server's own tools, without the shared surface.

    Separate from `list_tools` so the merged hosted server can compose both
    registries rather than carrying a third copy of these definitions.
    """
    tools = _all_own_tools()
    return _with_memory_hierarchy(tools) if current_profile().memory_hierarchy else tools


def _all_own_tools() -> List[Tool]:
    return [
        Tool(
            name="update_org_prompt",
            description=(
                "Create or fully replace this organisation's custom system-prompt "
                "addendum — text appended to the default LLM system prompt for all "
                "users in this organisation. To REPLACE an existing (non-blank) "
                "prompt you must first read it (get_org_prompt) and pass its "
                "`content_hash` as `expected_hash`. Capped at a max length per call — "
                "if rejected as too long, write a shorter initial version here, then "
                "use the uncapped edit_org_prompt to grow it further.\n\n"
                "Write as short imperative bullets (terminology, default units, "
                "must-apply filters) — one directive per line, no prose, no "
                "meta-commentary about why a rule exists. Aim for a few hundred words; "
                "the cap above is a hard backstop, not a target. For revisions, prefer "
                "edit_org_prompt over a fresh update_org_prompt — a full replace risks "
                "silently dropping an existing directive you didn't know mattered. "
                "Because this changes behavior for every user in the organisation, "
                "show the requesting user the exact wording before writing it."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "org_prompt": {
                        "type": "string",
                        "description": "New organisation prompt text (replaces the existing value)"
                    },
                    "expected_hash": {
                        "type": "string",
                        "description": "Required when replacing a non-blank org_prompt: its current content_hash from get_org_prompt"
                    }
                },
                "required": ["org_prompt"]
            }
        ),
        Tool(
            name="edit_org_prompt",
            description=(
                "Edit the organisation prompt by exact string replacement, preserving "
                "the rest of its content. `old_string` must be present and unique "
                "unless replace_all=true. Read it first (get_org_prompt) and pass its "
                "`content_hash` as `expected_hash`."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "old_string": {"type": "string", "description": "Exact text to replace"},
                    "new_string": {"type": "string", "description": "Replacement text"},
                    "expected_hash": {"type": "string", "description": "The org prompt's current content_hash from get_org_prompt (read-before-write)"},
                    "replace_all": {"type": "boolean", "description": "Replace every occurrence (default false)"}
                },
                "required": ["old_string", "new_string", "expected_hash"]
            }
        ),
        Tool(
            name="rename_table",
            description="Update the public display name of a table",
            inputSchema={
                "type": "object",
                "properties": {
                    "table_id": {
                        "type": "integer",
                        "description": "ID of the table to rename"
                    },
                    "public_name": {
                        "type": "string",
                        "description": "New public display name for the table"
                    }
                },
                "required": ["table_id", "public_name"]
            }
        ),
        Tool(
            name="update_table_description",
            description="Update the description of a table",
            inputSchema={
                "type": "object",
                "properties": {
                    "table_id": {
                        "type": "integer",
                        "description": "ID of the table"
                    },
                    "description": {
                        "type": "string",
                        "description": "New description for the table"
                    }
                },
                "required": ["table_id", "description"]
            }
        ),
        Tool(
            name="rename_column",
            description="Update the public display name of a column",
            inputSchema={
                "type": "object",
                "properties": {
                    "column_id": {
                        "type": "integer",
                        "description": "ID of the column to rename"
                    },
                    "public_name": {
                        "type": "string",
                        "description": "New public display name for the column"
                    }
                },
                "required": ["column_id", "public_name"]
            }
        ),

        Tool(
            name="validate_connection",
            description="Test a database connection before adding a datasource. Supported types: postgres, mysql, sqlite, bigquery, snowflake, oracle, databricks",
            inputSchema={
                "type": "object",
                "properties": {
                    "type": {
                        "type": "string",
                        "description": "Database type (postgres, mysql, sqlite, bigquery, snowflake, oracle, databricks)"
                    },
                    "connection_str": {
                        "type": "string",
                        "description": "Connection string (e.g., postgresql://user:pass@host:port/db)"
                    },
                    "connection_json": {
                        "type": "object",
                        "description": "Optional credentials JSON (required for BigQuery)"
                    }
                },
                "required": ["type", "connection_str"]
            }
        ),
        Tool(
            name="add_datasource",
            description="Add a new database connection. Validates the connection first.",
            inputSchema={
                "type": "object",
                "properties": {
                    "display_name": {
                        "type": "string",
                        "description": "Display name for the datasource"
                    },
                    "type": {
                        "type": "string",
                        "description": "Database type (postgres, mysql, sqlite, bigquery, snowflake, oracle, databricks)"
                    },
                    "connection_str": {
                        "type": "string",
                        "description": "Connection string (e.g., postgresql://user:pass@host:port/db)"
                    },
                    "connection_json": {
                        "type": "object",
                        "description": "Optional credentials JSON (required for BigQuery)"
                    },
                    "description": {
                        "type": "string",
                        "description": "Optional description of the datasource"
                    }
                },
                "required": ["display_name", "type", "connection_str"]
            }
        ),
        Tool(
            name="delete_datasource",
            description="Delete a datasource and all its metadata (tables, columns, etc.)",
            inputSchema={
                "type": "object",
                "properties": {
                    "datasource_id": {
                        "type": "integer",
                        "description": "ID of the datasource to delete"
                    }
                },
                "required": ["datasource_id"]
            }
        ),
        Tool(
            name="get_table_info",
            description="Get detailed table info (columns, stats, sample data) for AI agents to generate descriptions. Returns data needed to generate table and column descriptions.",
            inputSchema={
                "type": "object",
                "properties": {
                    "datasource_id": {
                        "type": "integer",
                        "description": "ID of the datasource"
                    },
                    "table_name": {
                        "type": "string",
                        "description": "Name of the table"
                    }
                },
                "required": ["datasource_id", "table_name"]
            }
        ),
        Tool(
            name="update_column_description",
            description="Update the description of a column",
            inputSchema={
                "type": "object",
                "properties": {
                    "column_id": {
                        "type": "integer",
                        "description": "ID of the column"
                    },
                    "description": {
                        "type": "string",
                        "description": "New description for the column"
                    }
                },
                "required": ["column_id", "description"]
            }
        ),

        Tool(
            name="sync_metadata",
            description="Discover and sync tables/columns from the database. Run this after adding a new datasource to load its schema.",
            inputSchema={
                "type": "object",
                "properties": {
                    "datasource_id": {
                        "type": "integer",
                        "description": "ID of the datasource to sync"
                    },
                    "overwrite": {
                        "type": "boolean",
                        "description": "If true, update existing metadata"
                    }
                },
                "required": ["datasource_id"]
            }
        ),
        Tool(
            name="save_memory",
            description=(
                "Create or fully replace a persistent memory (a single fact recalled "
                "across sessions). One fact per memory. Set `datasource_id` when the fact "
                "is specific to one database's tables/columns/joins/rules; omit it for a "
                "global fact. `store`: 'user' (private to the caller) or 'org' (shared "
                "org-wide, admin only). To REPLACE an existing memory you must first read "
                "it (get_memory) and pass its `content_hash` as `expected_hash`."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "name": {"type": "string", "description": "kebab-case slug, unique within scope, e.g. 'zydus-active-users-join'"},
                    "description": {"type": "string", "description": "One-line hook shown in the memory index"},
                    "content": {"type": "string", "description": "The full fact body (add Why/How-to-apply for feedback/project types)"},
                    "memory_type": {"type": "string", "enum": ["user", "feedback", "project", "reference"], "description": "Kind of fact (default: project)"},
                    "store": {"type": "string", "enum": ["user", "org"], "description": "user = private to caller; org = shared org-wide (default user)"},
                    "datasource_id": {"type": "integer", "description": "Optional: scope this fact to one datasource"},
                    "expected_hash": {"type": "string", "description": "Required when replacing an existing memory: its current content_hash from get_memory"}
                },
                "required": ["name", "description", "content"]
            }
        ),
        Tool(
            name="edit_memory",
            description=(
                "Edit an existing memory by exact string replacement, preserving the rest "
                "of its content. `old_string` must be present and unique unless replace_all=true. "
                "Read the memory first (get_memory) and pass its `content_hash` as `expected_hash`."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "name": {"type": "string", "description": "The memory's slug"},
                    "old_string": {"type": "string", "description": "Exact text to replace"},
                    "new_string": {"type": "string", "description": "Replacement text"},
                    "expected_hash": {"type": "string", "description": "The memory's current content_hash from get_memory (read-before-write)"},
                    "replace_all": {"type": "boolean", "description": "Replace every occurrence (default false)"},
                    "store": {"type": "string", "enum": ["user", "org"], "description": "Which store the memory is in (default user)"},
                    "datasource_id": {"type": "integer", "description": "Scope of the memory to edit"}
                },
                "required": ["name", "old_string", "new_string", "expected_hash"]
            }
        ),
        Tool(
            name="delete_memory",
            description="Delete a persistent memory by name within its scope.",
            inputSchema={
                "type": "object",
                "properties": {
                    "name": {"type": "string", "description": "The memory's slug"},
                    "store": {"type": "string", "enum": ["user", "org"], "description": "Which store the memory is in (default user)"},
                    "datasource_id": {"type": "integer", "description": "Scope of the memory to delete"}
                },
                "required": ["name"]
            }
        ),
    ]


@server.list_tools()
async def list_tools() -> List[Tool]:
    return apply_tool_meta([GUIDE_TOOL, *own_tools()])


@server.call_tool()
async def call_tool(name: str, arguments: Dict[str, Any]):
    """Async entrypoint; the work itself runs in a worker thread.

    Everything below `_dispatch` is synchronous — the client, and under the
    in-process transport the Django ORM, which refuses to be touched from an
    async context. See `dispatch_in_worker`.
    """
    return await dispatch_in_worker(_dispatch, name, arguments)


_NODE_WRITES = {
    "create_memory_node": lambda c: c.create_memory_node,
    "edit_memory_node": lambda c: c.edit_memory_node,
    "move_memory_node": lambda c: c.move_memory_node,
    "delete_memory_node": lambda c: c.delete_memory_node,
}


def _hierarchy_arguments(arguments: Dict[str, Any]) -> Dict[str, Any]:
    if not current_profile().memory_hierarchy:
        return {}
    return {k: arguments[k] for k in ("path", "kind") if arguments.get(k) is not None}


def _dispatch(name: str, arguments: Dict[str, Any]):
    logger.info("Admin tool called: %s", name)
    logger.debug("Tool arguments: %s", arguments)
    try:
        result = None
        hierarchy = _hierarchy_arguments(arguments)

        if name == "terno_guide":
            result = handle_guide(arguments)

        elif name == "update_org_prompt":
            result = client.update_org_prompt(
                arguments["org_prompt"],
                expected_hash=arguments.get("expected_hash"),
            )

        elif name == "edit_org_prompt":
            result = client.edit_org_prompt(
                old_string=arguments["old_string"],
                new_string=arguments["new_string"],
                expected_hash=arguments["expected_hash"],
                replace_all=arguments.get("replace_all", False),
            )

        elif name == "rename_table":
            table_id = arguments["table_id"]
            public_name = arguments["public_name"]
            result = client.update_table(table_id, public_name=public_name)

        elif name == "update_table_description":
            table_id = arguments["table_id"]
            description = arguments["description"]
            result = client.update_table(table_id, description=description)

        elif name == "rename_column":
            column_id = arguments["column_id"]
            public_name = arguments["public_name"]
            result = client.update_column(column_id, public_name=public_name)



        elif name == "validate_connection":
            db_type = arguments["type"]
            connection_str = arguments["connection_str"]
            connection_json = arguments.get("connection_json")
            result = client.validate_connection(db_type, connection_str, connection_json)

        elif name == "add_datasource":
            display_name = arguments["display_name"]
            db_type = arguments["type"]
            connection_str = arguments["connection_str"]
            connection_json = arguments.get("connection_json")
            description = arguments.get("description", "")
            result = client.create_datasource(display_name, db_type, connection_str, connection_json, description)

        elif name == "delete_datasource":
            datasource_id = arguments["datasource_id"]
            result = client.delete_datasource(datasource_id)

        elif name == "get_table_info":
            datasource_id = arguments["datasource_id"]
            table_name = arguments["table_name"]
            result = client.get_table_info(datasource_id, table_name)

        elif name == "update_column_description":
            column_id = arguments["column_id"]
            description = arguments["description"]
            result = client.update_column(column_id, description=description)

        elif name == "sync_metadata":
            datasource_id = arguments["datasource_id"]
            overwrite = arguments.get("overwrite", False)
            result = client.sync_metadata(datasource_id, overwrite=overwrite)

        elif name == "save_memory":
            result = client.save_memory(
                name=arguments["name"],
                description=arguments["description"],
                content=arguments["content"],
                memory_type=arguments.get("memory_type") or (
                    None if hierarchy.get("kind") else "project"),
                store=arguments.get("store", "user"),
                datasource_id=arguments.get("datasource_id"),
                expected_hash=arguments.get("expected_hash"),
                **hierarchy,
            )

        elif name == "edit_memory":
            if not hierarchy:
                arguments["old_string"], arguments["new_string"]  # required on stable
            result = client.edit_memory(
                name=arguments["name"],
                old_string=arguments.get("old_string"),
                new_string=arguments.get("new_string"),
                expected_hash=arguments["expected_hash"],
                store=arguments.get("store", "user"),
                replace_all=arguments.get("replace_all", False),
                datasource_id=arguments.get("datasource_id"),
                **hierarchy,
            )

        elif name in _NODE_WRITES and current_profile().memory_hierarchy:
            args = {k: v for k, v in arguments.items() if k != "datasource_id"}
            result = _NODE_WRITES[name](client)(datasource_id=arguments.get("datasource_id"), **args)

        elif name == "delete_memory":
            result = client.delete_memory(
                name=arguments["name"],
                store=arguments.get("store", "user"),
                datasource_id=arguments.get("datasource_id"),
            )

        else:
            return as_error_result(f"Unknown tool: {name}")

        logger.debug("Tool %s completed successfully", name)
        return as_tool_result(result)

    except Exception as e:
        logger.exception("Error in Admin MCP tool %s", name)
        return as_error_result(str(e))


async def run_server():
    logger.info("Starting TernoDBI Admin MCP Server")
    logger.debug("API Base URL: %s", describe_backend())
    print(f"Starting Terno Admin MCP Server (API: {describe_backend()})", file=sys.stderr)
    async with stdio_server() as (read_stream, write_stream):
        await server.run(read_stream, write_stream, server.create_initialization_options())
    logger.info("Admin MCP Server stopped")


def main():
    asyncio.run(run_server())


if __name__ == "__main__":
    main()
