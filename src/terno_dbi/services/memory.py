"""Memory service — persistent, scoped facts an agent can recall across sessions.
"""
import logging
import re
from collections import defaultdict

import reversion
from django.contrib.auth.models import User
from django.core.exceptions import ObjectDoesNotExist
from django.db import transaction
from django.db.models import Q

from terno_dbi.core.models import Memory, MemoryNode

logger = logging.getLogger(__name__)

MAX_NODE_DEPTH = 2          # domain / sub-domain
SPLIT_HINT_AT = 12          # direct memories before a node is flagged for splitting
_SLUG = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")

_KIND_FROM_TYPE = {"user": "preference", "feedback": "preference", "reference": "reference"}
_TYPE_FROM_KIND = {"preference": "feedback", "reference": "reference"}


class MemoryError(Exception):
    """Base for memory errors that map to caller-facing messages."""


class MemoryNotFound(MemoryError):
    pass


class MemoryConflict(MemoryError):
    """Read-before-write violated: missing/stale ``expected_hash`` on an update."""


class MemoryNotUnique(MemoryError):
    """``old_string`` matched more than once and ``replace_all`` was not set."""

    def __init__(self, count):
        self.count = count
        super().__init__(f"old_string is not unique (found {count} times)")


class MemoryNoMatch(MemoryError):
    """``old_string`` was not found in the memory body."""


class MemoryPermission(MemoryError):
    """Caller may not perform this write (e.g. missing author, or org store)."""


class MemoryInvalid(MemoryError):
    """Bad path, kind or node operation."""


# --- helpers ----------------------------------------------------------------

def _visible_qs(organisation_id, user_id):
    """Rows a user may read: all org-store memories + their own user-store ones."""
    return Memory.objects.filter(organisation_id=organisation_id).filter(
        Q(store=Memory.Store.ORG) | Q(store=Memory.Store.USER, created_by_id=user_id)
    )


def _set_revision_meta(user_id, comment):
    """Attach the acting user + a comment to the current reversion revision."""
    reversion.set_comment(comment)
    if user_id:
        user = User.objects.filter(id=user_id).first()
        if user:
            reversion.set_user(user)


def _scope_label(data_source_id):
    return f"datasource {data_source_id}" if data_source_id else "global memory"


def _check_kind(kind):
    if kind not in Memory.Kind.values:
        raise MemoryInvalid(
            f"Invalid kind '{kind}'. Use one of: {', '.join(Memory.Kind.values)}.")
    return kind



def normalize_path(path):
    if path is None:
        return ""
    if not isinstance(path, str):
        raise MemoryInvalid("path must be a string, e.g. 'sales/secondary'.")
    path = path.strip().strip("/").lower()
    if not path:
        return ""
    parts = path.split("/")
    if len(parts) > MAX_NODE_DEPTH or not all(
            _SLUG.fullmatch(p) and len(p) <= 60 for p in parts):
        raise MemoryInvalid(
            f"Invalid path '{path}'. Use '' (root), a domain like 'sales', or a "
            f"sub-domain like 'sales/secondary': kebab-case, at most {MAX_NODE_DEPTH} parts.")
    return path


def _nodes(organisation_id, data_source_id):
    return MemoryNode.objects.filter(
        organisation_id=organisation_id, data_source_id=data_source_id)


def _root(organisation_id, data_source_id):
    return _nodes(organisation_id, data_source_id).filter(
        parent__isnull=True, slug="").first()


def _paths(nodes):
    by_id = {n.id: n for n in nodes}
    out = {}

    def path(n):
        if n.id not in out:
            parent = by_id.get(n.parent_id)
            out[n.id] = f"{path(parent)}/{n.slug}" if parent else n.slug
        return out[n.id]

    for n in nodes:
        path(n)
    return out


def _existing_paths(organisation_id, data_source_id):
    folders = list(_nodes(organisation_id, data_source_id).exclude(slug=""))
    return sorted(_paths(folders).values())


def find_node(organisation_id, data_source_id, path):
    path = normalize_path(path)
    if not path:
        return None
    node = None
    for slug in path.split("/"):
        node = _nodes(organisation_id, data_source_id).filter(parent=node, slug=slug).first()
        if node is None:
            known = _existing_paths(organisation_id, data_source_id)
            raise MemoryInvalid(
                f"No node '{path}' in {_scope_label(data_source_id)}. Existing nodes: "
                f"{', '.join(known) or 'none'}. Use one of these, '' for the root, or "
                f"create it first with create_node.")
    return node


def node_path(node):
    return node.path if node is not None else ""


def _scope_tree(organisation_id, user_id, data_source_id):
    nodes = list(_nodes(organisation_id, data_source_id))
    root = next((n for n in nodes if n.parent_id is None and not n.slug), None)
    folders = [n for n in nodes if n.slug]
    mems = (_visible_qs(organisation_id, user_id)
            .filter(data_source_id=data_source_id)
            .values("name", "description", "kind", "store", "node_id")
            .order_by("name"))
    by_node = defaultdict(list)
    for m in mems:
        by_node[m["node_id"]].append(m)
    return root, folders, _paths(folders), by_node


def _memory_line(m):
    private = " (private)" if m["store"] == Memory.Store.USER else ""
    return f"- [{m['kind']}] {m['name']} — {m['description']}{private}"


def _subtree_count(node, children, by_node):
    return len(by_node[node.id]) + sum(
        _subtree_count(c, children, by_node) for c in children[node.id])


def _scope_heading(organisation_id, data_source_id):
    if data_source_id is None:
        return "## Global — applies to every datasource"
    from terno_dbi.core.models import DataSource
    ds = DataSource.objects.filter(id=data_source_id).first()
    return f"## Datasource {data_source_id} — {ds.display_name if ds else '?'}"


def _render_scope(organisation_id, user_id, data_source_id):
    root, folders, paths, by_node = _scope_tree(organisation_id, user_id, data_source_id)
    if root is None and not folders and not by_node:
        return None

    children = defaultdict(list)
    for f in sorted(folders, key=lambda n: n.slug):
        children[f.parent_id].append(f)

    lines = [_scope_heading(organisation_id, data_source_id)]
    if root is not None and root.description:
        lines.append(f"Overview: {root.description}")
    if root is not None and root.summary:
        lines.append(root.summary.strip())
    lines.extend(_memory_line(m) for m in by_node[None])

    def folder(node, level):
        count = _subtree_count(node, children, by_node)
        hint = ""
        if len(by_node[node.id]) > SPLIT_HINT_AT:
            hint = " [consider splitting]"
        elif count < 2:
            hint = " [consider merging up]"
        lines.append(f"{'#' * level} {paths[node.id]} — {node.description} "
                     f"[{count} memories]{hint}")
        lines.extend(_memory_line(m) for m in by_node[node.id])
        for child in children[node.id]:
            folder(child, level + 1)

    for top in children[None]:
        folder(top, 3)
    return "\n".join(lines)


def _visible_scopes(organisation_id, user_id):
    ids = set(_visible_qs(organisation_id, user_id).values_list("data_source_id", flat=True))
    ids |= set(MemoryNode.objects.filter(organisation_id=organisation_id)
               .values_list("data_source_id", flat=True))
    return sorted(ids, key=lambda i: (i is not None, i or 0))


def render_tree(organisation_id, user_id, data_source_id=None, all_scopes=False):
    if all_scopes:
        scopes = _visible_scopes(organisation_id, user_id)
    else:
        scopes = [None] if data_source_id is None else [None, data_source_id]
    blocks = [b for b in (_render_scope(organisation_id, user_id, s) for s in scopes) if b]
    if not blocks:
        return "# Memory tree\n\n(empty)"
    return "# Memory tree\n\n" + "\n\n".join(blocks)


def open_node(organisation_id, user_id, data_source_id, path):
    path = normalize_path(path)
    node = find_node(organisation_id, data_source_id, path)
    root = _root(organisation_id, data_source_id)
    holder = node if node is not None else root

    chain = []
    n = node
    while n is not None:
        chain.append(n)
        n = n.parent
    chain.reverse()

    visible = _visible_qs(organisation_id, user_id)
    rule_sources = []
    if data_source_id is not None:
        rule_sources.append(("global", visible.filter(data_source__isnull=True, node__isnull=True)))
    rule_sources.append(("root", visible.filter(data_source_id=data_source_id, node__isnull=True)))
    rule_sources += [(c.path, visible.filter(node=c)) for c in chain]

    lines = [f"# Node: {path or '(root)'} — {_scope_label(data_source_id)}"]
    if holder is not None and holder.description:
        lines.append(holder.description)
    if holder is not None and holder.summary:
        lines.append("")
        lines.append(holder.summary.strip())

    rules = []
    for source, qs in rule_sources:
        for m in qs.filter(kind=Memory.Kind.RULE).order_by("name"):
            rules.append(f"### {source} › {m.name}\n{m.content.strip()}")
    lines.append("")
    lines.append("## Rules that apply here")
    lines.extend(rules or ["(none)"])

    here = (visible.filter(data_source_id=data_source_id, node=node)
            .exclude(kind=Memory.Kind.RULE).order_by("name")
            .values("name", "description", "kind", "store"))
    lines.append("")
    lines.append("## Memories in this node")
    lines.extend([_memory_line(m) for m in here] or ["(none)"])

    subs = (_nodes(organisation_id, data_source_id).filter(parent=node)
            .exclude(slug="").order_by("slug"))
    if subs:
        lines.append("")
        lines.append("## Sub-nodes")
        for s in subs:
            count = visible.filter(Q(node=s) | Q(node__parent=s)).count()
            lines.append(f"- {s.path} — {s.description} [{count} memories]")

    lines.append("")
    lines.append("Read a memory in full with get_memory(name, datasource_id).")
    node_hash = holder.content_hash if holder is not None else None
    return "\n".join(lines), node_hash



def serialize(mem):
    """Full memory (metadata + body + content_hash)."""
    return {
        "name": mem.name,
        "description": mem.description,
        "type": mem.memory_type,
        "kind": mem.kind,
        "path": node_path(mem.node),
        "scope": mem.scope,
        "datasource_id": mem.data_source_id,
        "datasource_name": mem.data_source.display_name if mem.data_source_id else None,
        "store": mem.store,
        "created_by": mem.created_by.username if mem.created_by_id else None,
        "content": mem.content,
        "content_hash": mem.content_hash,
    }


_INDEX_FIELDS = ("name", "description", "memory_type", "kind", "store", "node_id",
                 "data_source_id", "data_source__display_name")


def _org_paths(organisation_id):
    return _paths(list(MemoryNode.objects.filter(organisation_id=organisation_id).exclude(slug="")))


def _index_row(v, paths):
    """One index entry (no body) from a ``.values()`` dict."""
    return {
        "name": v["name"],
        "description": v["description"],
        "type": v["memory_type"],
        "kind": v["kind"],
        "path": paths.get(v["node_id"], ""),
        "store": v["store"],
        "scope": ("datasource:%s" % v["data_source_id"]
                  if v["data_source_id"] else "global"),
        "datasource_id": v["data_source_id"],
        "datasource_name": v.get("data_source__display_name"),
    }


# --- read side --------------------------------------------------------------

def list_memories(organisation_id, user_id, data_source_id=None):
    """The memory index (name/description/kind/path/scope only — never the body).

    Omit ``data_source_id`` to list every visible memory (all scopes). Pass it
    to restrict to global + that datasource's memories.
    """
    qs = _visible_qs(organisation_id, user_id)
    if data_source_id is not None:
        qs = qs.filter(Q(data_source__isnull=True) | Q(data_source_id=data_source_id))
    rows = qs.values(*_INDEX_FIELDS).order_by("store", "data_source_id", "name")
    paths = _org_paths(organisation_id)
    return [_index_row(r, paths) for r in rows]


def render_index(rows):
    """Render index rows as grouped markdown text (a convenience for clients).

    Groups under ``## Global`` and one ``## Datasource <id> — <name>`` per
    database, one line per memory: ``- [name](name) — description``.
    """
    if not rows:
        return "# Memory Index\n\n(empty)"
    globals_ = [r for r in rows if r["datasource_id"] is None]
    by_ds = {}
    for r in rows:
        if r["datasource_id"] is not None:
            by_ds.setdefault((r["datasource_id"], r["datasource_name"]), []).append(r)

    lines = ["# Memory Index", ""]
    if globals_:
        lines.append("## Global")
        for r in globals_:
            lines.append(f"- [{r['name']}]({r['name']}) — {r['description']}")
        lines.append("")
    for (ds_id, ds_name) in sorted(by_ds, key=lambda k: k[0]):
        lines.append(f"## Datasource {ds_id} — {ds_name}")
        for r in by_ds[(ds_id, ds_name)]:
            lines.append(f"- [{r['name']}]({r['name']}) — {r['description']}")
        lines.append("")
    return "\n".join(lines).strip()


def read_memory(organisation_id, user_id, name, data_source_id=None):
    qs = _visible_qs(organisation_id, user_id).filter(name=name)
    obj = None
    if data_source_id is not None:
        obj = qs.filter(data_source_id=data_source_id).first()
    if obj is None:
        obj = qs.order_by("data_source_id").first()  # global (NULL) first
    if obj is None:
        raise MemoryNotFound(name)
    return obj


def grep_memory(organisation_id, user_id, pattern, data_source_id=None):
    """Regex search over the bodies of visible memories."""
    qs = _visible_qs(organisation_id, user_id).filter(content__iregex=pattern)
    if data_source_id is not None:
        qs = qs.filter(Q(data_source__isnull=True) | Q(data_source_id=data_source_id))
    paths = _org_paths(organisation_id)
    return [_index_row(r, paths) for r in qs.values(*_INDEX_FIELDS)]


# --- write side -------------------------------------------------------------

def _identity(organisation_id, store, name, data_source_id, created_by_id):
    """Scope identity for get/update. For org store the name is shared across
    the org (created_by is NOT part of identity); for user store it is."""
    ident = dict(
        organisation_id=organisation_id, store=store,
        name=name, data_source_id=data_source_id,
    )
    if store == Memory.Store.USER:
        ident["created_by_id"] = created_by_id
    return ident


@transaction.atomic
@reversion.create_revision()
def write_memory(organisation_id, name, description, memory_type, content,
                 store, created_by_id, data_source_id=None, expected_hash=None,
                 path=None, kind=None):
    if created_by_id is None:
        raise MemoryPermission("created_by is required — a memory must have an author.")
    if kind is not None:
        _check_kind(kind)
    node = find_node(organisation_id, data_source_id, path) if path is not None else None

    ident = _identity(organisation_id, store, name, data_source_id, created_by_id)
    existing = Memory.objects.select_for_update().filter(**ident).first()

    if existing is None:
        kind = kind or _KIND_FROM_TYPE.get(memory_type, Memory.Kind.FACT)
        create_kwargs = dict(ident)
        create_kwargs.setdefault("created_by_id", created_by_id)  # org store: set author
        obj = Memory.objects.create(
            description=description,
            memory_type=memory_type or _TYPE_FROM_KIND.get(kind, Memory.MemoryType.PROJECT),
            content=content, node=node, kind=kind, **create_kwargs,
        )
        _set_revision_meta(created_by_id, f"create memory '{name}'")
        logger.info("Memory created: org=%s store=%s name=%s ds=%s path=%s",
                    organisation_id, store, name, data_source_id, node_path(node))
        return obj, "create"

    if expected_hash is None:
        raise MemoryConflict(
            f"'{name}' already exists — read it first, then pass its content_hash "
            f"as expected_hash to confirm you are replacing the current content."
        )
    if expected_hash != existing.content_hash:
        raise MemoryConflict(
            f"'{name}' changed since you last read it. Re-read it and re-apply "
            f"your change (expected_hash did not match the current content)."
        )

    existing.description = description
    if memory_type is not None:
        existing.memory_type = memory_type
    if kind is not None:
        existing.kind = kind
    if path is not None:
        existing.node = node
    existing.content = content
    existing.save()
    _set_revision_meta(created_by_id, f"update memory '{name}'")
    logger.info("Memory updated: org=%s store=%s name=%s", organisation_id, store, name)
    return existing, "update"


@transaction.atomic
@reversion.create_revision()
def edit_memory(organisation_id, name, old_string, new_string, store,
                created_by_id, expected_hash, replace_all=False,
                data_source_id=None, path=None, kind=None):
    if old_string is None and path is None and kind is None:
        raise MemoryInvalid("Nothing to change: pass old_string/new_string, path or kind.")
    if kind is not None:
        _check_kind(kind)
    ident = _identity(organisation_id, store, name, data_source_id, created_by_id)
    try:
        obj = Memory.objects.select_for_update().get(**ident)
    except ObjectDoesNotExist:
        raise MemoryNotFound(name)

    if expected_hash is None or expected_hash != obj.content_hash:
        raise MemoryConflict(
            f"'{name}' must be read immediately before editing — expected_hash "
            f"missing or stale. Re-read it and re-apply your change."
        )

    count = 0
    if old_string is not None:
        count = obj.content.count(old_string)
        if count == 0:
            raise MemoryNoMatch(f"old_string not found in '{name}'.")
        if count > 1 and not replace_all:
            raise MemoryNotUnique(count)
        obj.content = obj.content.replace(
            old_string, new_string, -1 if replace_all else 1
        )
    if path is not None:
        obj.node = find_node(organisation_id, data_source_id, path)
    if kind is not None:
        obj.kind = kind
    obj.save()
    _set_revision_meta(created_by_id, f"edit memory '{name}'")
    logger.info("Memory edited: org=%s name=%s replacements=%d path=%s",
                organisation_id, name, count if replace_all else min(count, 1), path)
    return obj


@transaction.atomic
@reversion.create_revision()
def delete_memory(organisation_id, name, store, created_by_id, data_source_id=None):
    ident = _identity(organisation_id, store, name, data_source_id, created_by_id)
    qs = Memory.objects.filter(**ident)
    exists = qs.exists()
    if exists:
        _set_revision_meta(created_by_id, f"delete memory '{name}'")
    deleted, _ = qs.delete()
    logger.info("Memory delete: org=%s store=%s name=%s removed=%d",
                organisation_id, store, name, deleted)
    return deleted


def _split(path):
    parts = path.split("/")
    return "/".join(parts[:-1]), parts[-1]


@transaction.atomic
@reversion.create_revision()
def create_node(organisation_id, data_source_id, path, description, summary,
                created_by_id):
    path = normalize_path(path)
    if not path:
        raise MemoryInvalid("The root always exists; write its overview with edit_node(path='').")
    if not (description or "").strip():
        raise MemoryInvalid("description is required: one line saying what this node covers.")
    parent_path, slug = _split(path)
    parent = find_node(organisation_id, data_source_id, parent_path)
    if _nodes(organisation_id, data_source_id).filter(parent=parent, slug=slug).exists():
        raise MemoryConflict(f"Node '{path}' already exists in {_scope_label(data_source_id)}.")
    node = MemoryNode.objects.create(
        organisation_id=organisation_id, data_source_id=data_source_id, parent=parent,
        slug=slug, description=description.strip(), summary=summary or "",
        created_by_id=created_by_id,
    )
    _set_revision_meta(created_by_id, f"create memory node '{path}'")
    logger.info("Memory node created: org=%s ds=%s path=%s", organisation_id, data_source_id, path)
    return node


@transaction.atomic
@reversion.create_revision()
def edit_node(organisation_id, data_source_id, path, created_by_id,
              description=None, summary=None, expected_hash=None):
    if description is None and summary is None:
        raise MemoryInvalid("Nothing to change: pass description and/or summary.")
    path = normalize_path(path)
    if path:
        node = find_node(organisation_id, data_source_id, path)
    else:
        node = _root(organisation_id, data_source_id)
    if node is not None:
        if expected_hash is None or expected_hash != node.content_hash:
            raise MemoryConflict(
                f"Node '{path or '(root)'}' must be read immediately before editing — "
                f"pass the node_hash from open_node as expected_hash.")
    else:
        node = MemoryNode(organisation_id=organisation_id, data_source_id=data_source_id,
                          parent=None, slug="", created_by_id=created_by_id)
    if description is not None:
        node.description = description.strip()
    if summary is not None:
        node.summary = summary
    node.save()
    _set_revision_meta(created_by_id, f"edit memory node '{path or '(root)'}'")
    return node


@transaction.atomic
@reversion.create_revision()
def move_node(organisation_id, data_source_id, path, new_parent_path, created_by_id,
              new_slug=None):
    path = normalize_path(path)
    if not path:
        raise MemoryInvalid("The root cannot be moved.")
    node = find_node(organisation_id, data_source_id, path)
    new_parent = find_node(organisation_id, data_source_id, new_parent_path)
    slug = node.slug if new_slug is None else normalize_path(new_slug)
    if not slug or "/" in slug:
        raise MemoryInvalid("new_slug must be one kebab-case part, e.g. 'secondary'.")
    if new_parent is not None:
        if new_parent.id == node.id or new_parent.parent_id == node.id:
            raise MemoryInvalid(f"Cannot move '{path}' inside itself.")
        if new_parent.parent_id is not None:
            raise MemoryInvalid(
                f"'{new_parent.path}' is already a sub-domain; nodes go at most "
                f"{MAX_NODE_DEPTH} levels deep.")
        if node.children.exists():
            raise MemoryInvalid(
                f"'{path}' has sub-domains, so it can only stay a domain. Move its "
                f"sub-domains out first.")
    clash = (_nodes(organisation_id, data_source_id).filter(parent=new_parent, slug=slug)
             .exclude(pk=node.pk))
    if clash.exists():
        raise MemoryConflict(f"A node '{slug}' already exists there.")
    node.parent = new_parent
    node.slug = slug
    node.save()
    _set_revision_meta(created_by_id, f"move memory node '{path}' to '{node.path}'")
    return node


@transaction.atomic
@reversion.create_revision()
def delete_node(organisation_id, data_source_id, path, created_by_id):
    path = normalize_path(path)
    if not path:
        raise MemoryInvalid("The root cannot be deleted; clear its overview with edit_node.")
    node = find_node(organisation_id, data_source_id, path)
    subs = node.children.count()
    mems = node.memories.count()
    if subs or mems:
        raise MemoryConflict(
            f"Node '{path}' still holds {mems} memories (some may be private to other "
            f"users) and {subs} sub-nodes. Move or delete them first.")
    _set_revision_meta(created_by_id, f"delete memory node '{path}'")
    node.delete()
    return 1


# --- cross-server transfer ---------------------------------------------------

class _NotSet:
    def __repr__(self):
        return "NOT_SET"


NOT_SET = _NotSet()


def export_row(mem):
    """One Memory as a natural-key-addressed dict, for a portable JSON export.
    """
    return {
        "organisation_subdomain": mem.organisation.subdomain,
        "store": mem.store,
        "datasource_display_name": mem.data_source.display_name if mem.data_source_id else None,
        "name": mem.name,
        "description": mem.description,
        "memory_type": mem.memory_type,
        "kind": mem.kind,
        "path": node_path(mem.node),
        "content": mem.content,
        "created_at": mem.created_at.isoformat(),
        "updated_at": mem.updated_at.isoformat(),
    }


def export_node_row(node):
    return {
        "datasource_display_name": node.data_source.display_name if node.data_source_id else None,
        "path": node.path,
        "description": node.description,
        "summary": node.summary,
    }


def nodes_for_export(memories):
    nodes, scopes = {}, set()
    for mem in memories:
        scopes.add((mem.organisation_id, mem.data_source_id))
        n = mem.node
        while n is not None:
            nodes[n.id] = n
            n = n.parent
    for org_id, ds_id in scopes:
        root = _root(org_id, ds_id)
        if root is not None:
            nodes[root.id] = root
    return sorted(nodes.values(), key=lambda n: (n.data_source_id or 0, n.path.count("/"), n.path))


def _import_datasource(row, force_datasource_id):
    from terno_dbi.core.models import DataSource

    if force_datasource_id is not NOT_SET:
        if force_datasource_id is None:
            return None, None, None
        ds = DataSource.objects.filter(id=force_datasource_id).first()
        if ds is None:
            return None, None, f"selected datasource id {force_datasource_id} no longer exists"
        return ds, None, None
    if row.get("datasource_display_name"):
        ds = DataSource.objects.filter(display_name=row["datasource_display_name"]).first()
        if ds is None:
            return None, None, f"unknown datasource '{row['datasource_display_name']}'"
        return ds, None, None
    if row.get("data_source_id"):
        return None, "datasource id not portable across servers; imported as global", None
    return None, None, None


def _ensure_path(organisation_id, data_source_id, path, created_by_id):
    path = normalize_path(path)
    node = None
    for slug in path.split("/") if path else []:
        found = _nodes(organisation_id, data_source_id).filter(parent=node, slug=slug).first()
        if found is None:
            if node is not None and node.parent_id is not None:
                raise MemoryInvalid(f"path '{path}' is too deep")
            found = MemoryNode.objects.create(
                organisation_id=organisation_id, data_source_id=data_source_id,
                parent=node, slug=slug, created_by_id=created_by_id)
        node = found
    return node


def import_node_row(row, target_organisation_id, importing_user_id, can_write_org_memory,
                    force_datasource_id=NOT_SET):
    if not can_write_org_memory:
        return "skipped", "you don't have permission to write organisation-wide memories"
    data_source, note, error = _import_datasource(row, force_datasource_id)
    if error:
        return "skipped", error
    ds_id = data_source.id if data_source else None
    try:
        path = normalize_path(row.get("path"))
        if path:
            node = _ensure_path(target_organisation_id, ds_id, path, importing_user_id)
        else:
            node = _root(target_organisation_id, ds_id) or MemoryNode.objects.create(
                organisation_id=target_organisation_id, data_source_id=ds_id, slug="",
                created_by_id=importing_user_id)
    except MemoryError as e:
        return "error", str(e)
    if node.description or node.summary:
        return "skipped", "node already exists"
    node.description = row.get("description", "")
    node.summary = row.get("summary", "")
    node.save()
    return "created", note


def import_row(row, target_organisation_id, importing_user_id, can_write_org_memory,
               force_datasource_id=NOT_SET):
    """``can_write_org_memory`` gates ``store='org'`` rows the same way the
    caller's own permission check does elsewhere (Django admin, agent tools)
    — rows requesting org store are skipped, not silently downgraded, when
    the importing user isn't allowed to write org memory.

    Rows from the earlier domains format are converted: ``kind='domain'``
    becomes a node, ``domain_path`` becomes ``path``.
    """
    if row.get("kind") == "domain":
        return import_node_row(
            {**row, "path": row.get("domain_path") or row.get("path"),
             "summary": row.get("content", "")},
            target_organisation_id, importing_user_id, can_write_org_memory,
            force_datasource_id=force_datasource_id)

    name = row.get("name")
    store = row.get("store") or Memory.Store.ORG
    if not name:
        return "skipped", "missing 'name'"
    if store == Memory.Store.ORG and not can_write_org_memory:
        return "skipped", "you don't have permission to write organisation-wide memories"

    author = User.objects.filter(id=importing_user_id).first()
    if author is None:
        return "skipped", "importing user no longer exists"

    data_source, detail_note, error = _import_datasource(row, force_datasource_id)
    if error:
        return "skipped", error
    ds_id = data_source.id if data_source else None

    ident = dict(
        organisation_id=target_organisation_id, store=store, name=name,
        data_source_id=ds_id,
    )
    if store == Memory.Store.USER:
        ident["created_by_id"] = author.id
    if Memory.objects.filter(**ident).exists():
        return "skipped", "already exists"

    kind = row.get("kind") if row.get("kind") in Memory.Kind.values else None
    try:
        path = row.get("path", row.get("domain_path")) or ""
        if path and can_write_org_memory:
            _ensure_path(target_organisation_id, ds_id, path, author.id)
        _, action = write_memory(
            organisation_id=target_organisation_id, name=name,
            description=row.get("description", ""),
            memory_type=row.get("memory_type", "reference"),
            content=row.get("content", ""), store=store,
            created_by_id=author.id, data_source_id=ds_id, path=path, kind=kind,
        )
        return action, detail_note
    except MemoryError as e:
        return "error", str(e)
