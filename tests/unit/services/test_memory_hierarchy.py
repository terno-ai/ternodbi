import pytest
from django.contrib.auth.models import User

from terno_dbi.core.models import CoreOrganisation, DataSource, Memory, MemoryNode
from terno_dbi.services import memory as svc
from terno_dbi.services.memory import MemoryConflict, MemoryInvalid

pytestmark = pytest.mark.django_db


@pytest.fixture
def admin():
    return User.objects.create_user(username="admin")


@pytest.fixture
def other():
    return User.objects.create_user(username="other")


@pytest.fixture
def org(admin):
    return CoreOrganisation.objects.create(name="Org", subdomain="org", owner=admin)


@pytest.fixture
def ds(org):
    return DataSource.objects.create(
        display_name="zydus", type="postgres", connection_str="postgresql://x/y",
        enabled=True, organisation=org)


def save(org, user, ds, name, kind="fact", path="", content="body", store="org", **kw):
    obj, _ = svc.write_memory(
        organisation_id=org.id, name=name, description=f"about {name}", memory_type=None,
        content=content, store=store, created_by_id=user.id,
        data_source_id=ds.id if ds else None, path=path, kind=kind, **kw)
    return obj


@pytest.fixture
def tree(org, admin, ds):
    """root: calendar rule; sales: status rule + targets metric;
    sales/secondary: tls metric (with its own status condition)."""
    svc.edit_node(org.id, ds.id, "", admin.id, description="Zydus DWH", summary="Facts and dims.")
    svc.create_node(org.id, ds.id, "sales", "Primary/secondary sales", "", admin.id)
    svc.create_node(org.id, ds.id, "sales/secondary", "Secondary sales", "", admin.id)
    svc.create_node(org.id, ds.id, "offtake", "EC/MT offtake", "", admin.id)
    save(org, admin, None, "date-format", kind="preference")
    save(org, admin, None, "global-rule", kind="rule", content="GLOBAL RULE BODY")
    save(org, admin, ds, "calendar", kind="rule", content="CALENDAR RULE BODY")
    save(org, admin, ds, "sales-status", kind="rule", path="sales", content="SALES RULE BODY")
    save(org, admin, ds, "targets", kind="metric", path="sales", content="TARGETS BODY")
    save(org, admin, ds, "tls", kind="metric", path="sales/secondary",
         content="TLS STATUS: Delivered only")
    save(org, admin, ds, "offtake-rule", kind="rule", path="offtake", content="OFFTAKE RULE BODY")


class TestTree:
    def test_renders_every_level_with_one_line_per_memory(self, org, admin, ds, tree):
        text = svc.render_tree(org.id, admin.id, all_scopes=True)

        assert "## Global — applies to every datasource" in text
        assert f"## Datasource {ds.id} — zydus" in text
        assert "Overview: Zydus DWH" in text and "Facts and dims." in text
        assert "- [rule] calendar — about calendar" in text
        assert "### sales — Primary/secondary sales [3 memories]" in text
        assert "#### sales/secondary — Secondary sales [1 memories] [consider merging up]" in text
        assert "- [metric] tls — about tls" in text
        assert "BODY" not in text

    def test_private_memories_show_only_to_their_owner(self, org, admin, other, ds, tree):
        save(org, other, ds, "my-note", path="sales", store="user")

        assert "my-note — about my-note (private)" in svc.render_tree(org.id, other.id, ds.id)
        assert "my-note" not in svc.render_tree(org.id, admin.id, ds.id)


class TestOpenNode:
    def test_returns_inherited_rules_in_full(self, org, admin, ds, tree):
        text, _ = svc.open_node(org.id, admin.id, ds.id, "sales/secondary")

        assert "### global › global-rule\nGLOBAL RULE BODY" in text
        assert "### root › calendar\nCALENDAR RULE BODY" in text
        assert "### sales › sales-status\nSALES RULE BODY" in text
        assert "- [metric] tls — about tls" in text

    def test_rules_never_spread_sideways_or_out_of_a_metric(self, org, admin, ds, tree):
        text, _ = svc.open_node(org.id, admin.id, ds.id, "sales")

        assert "OFFTAKE RULE BODY" not in text  # sibling domain's rule
        assert "TLS STATUS" not in text          # condition inside a metric
        assert "TARGETS BODY" not in text        # non-rule memories are one line
        assert "- [metric] targets — about targets" in text
        assert "- sales/secondary — Secondary sales [1 memories]" in text

    def test_root_lists_domains_and_returns_its_hash(self, org, admin, ds, tree):
        text, node_hash = svc.open_node(org.id, admin.id, ds.id, "")

        assert "# Node: (root)" in text and "Zydus DWH" in text
        assert "- offtake — EC/MT offtake" in text
        assert node_hash == svc._root(org.id, ds.id).content_hash

    def test_unknown_node_lists_the_existing_ones(self, org, admin, ds, tree):
        with pytest.raises(MemoryInvalid, match="Existing nodes: offtake, sales, sales/secondary"):
            svc.open_node(org.id, admin.id, ds.id, "orders")


class TestMemoryPlacement:
    def test_save_needs_an_existing_node(self, org, admin, ds, tree):
        with pytest.raises(MemoryInvalid, match="No node 'orders'"):
            save(org, admin, ds, "fill-rate", path="orders")

    def test_kind_and_type_default_from_each_other(self, org, admin, ds):
        obj, _ = svc.write_memory(org.id, "pref", "d", "feedback", "c", "org", admin.id)
        assert (obj.kind, obj.node) == ("preference", None)
        obj = save(org, admin, None, "pointer", kind="reference")
        assert obj.memory_type == "reference"

    def test_replace_without_path_keeps_the_node(self, org, admin, ds, tree):
        mem = Memory.objects.get(name="targets")
        obj, _ = svc.write_memory(
            org.id, "targets", "d", None, "new", "org", admin.id, data_source_id=ds.id,
            expected_hash=mem.content_hash)
        assert (obj.node.path, obj.kind) == ("sales", "metric")

    def test_edit_can_move_without_resending_the_body(self, org, admin, ds, tree):
        mem = Memory.objects.get(name="targets")
        obj = svc.edit_memory(org.id, "targets", None, None, "org", admin.id,
                              mem.content_hash, data_source_id=ds.id, path="offtake")
        assert (obj.node.path, obj.content) == ("offtake", "TARGETS BODY")

    def test_edit_with_nothing_to_change_is_rejected(self, org, admin, ds, tree):
        with pytest.raises(MemoryInvalid):
            svc.edit_memory(org.id, "targets", None, None, "org", admin.id, "h",
                            data_source_id=ds.id)

    def test_bad_kind_is_rejected(self, org, admin, ds):
        with pytest.raises(MemoryInvalid, match="Invalid kind"):
            save(org, admin, ds, "x", kind="domain")


class TestNodes:
    def test_depth_is_capped_at_sub_domain(self, org, admin, ds, tree):
        with pytest.raises(MemoryInvalid, match="at most 2 parts"):
            svc.create_node(org.id, ds.id, "sales/secondary/tls", "d", "", admin.id)

    def test_parent_must_exist_and_names_are_unique(self, org, admin, ds, tree):
        with pytest.raises(MemoryInvalid):
            svc.create_node(org.id, ds.id, "orders/fill-rate", "d", "", admin.id)
        with pytest.raises(MemoryConflict):
            svc.create_node(org.id, ds.id, "sales", "d", "", admin.id)

    def test_root_overview_needs_its_hash_once_written(self, org, admin, ds, tree):
        with pytest.raises(MemoryConflict):
            svc.edit_node(org.id, ds.id, "", admin.id, summary="x")
        _, node_hash = svc.open_node(org.id, admin.id, ds.id, "")
        node = svc.edit_node(org.id, ds.id, "", admin.id, summary="x", expected_hash=node_hash)
        assert node.summary == "x"

    def test_move_domain_under_another_and_rename(self, org, admin, ds, tree):
        node = svc.move_node(org.id, ds.id, "offtake", "sales", admin.id, new_slug="offtake-ec")
        assert node.path == "sales/offtake-ec"
        assert Memory.objects.get(name="offtake-rule").node.path == "sales/offtake-ec"

    def test_a_domain_with_sub_domains_cannot_go_deeper(self, org, admin, ds, tree):
        with pytest.raises(MemoryInvalid, match="has sub-domains"):
            svc.move_node(org.id, ds.id, "sales", "offtake", admin.id)

    def test_only_empty_nodes_can_be_deleted(self, org, admin, ds, tree):
        with pytest.raises(MemoryConflict, match="still holds 1 memories"):
            svc.delete_node(org.id, ds.id, "offtake", admin.id)
        svc.create_node(org.id, ds.id, "orders", "d", "", admin.id)
        svc.delete_node(org.id, ds.id, "orders", admin.id)
        assert not MemoryNode.objects.filter(slug="orders").exists()


class TestTransfer:
    def test_export_carries_nodes_with_their_parents_and_root(self, org, admin, ds, tree):
        nodes = svc.nodes_for_export([Memory.objects.get(name="tls")])
        assert [n.path for n in nodes] == ["", "sales", "sales/secondary"]

    def test_import_converts_the_earlier_domains_format(self, org, admin, ds):
        rows = [
            {"name": "zydus-sales-domain", "kind": "domain", "domain_path": "sales",
             "description": "Sales", "content": "Start from factsecondary.",
             "datasource_display_name": "zydus"},
            {"name": "tls", "kind": "metric", "domain_path": "sales/secondary",
             "description": "TLS", "content": "c", "memory_type": "reference",
             "datasource_display_name": "zydus"},
        ]
        results = [svc.import_row(r, org.id, admin.id, True) for r in rows]

        assert [a for a, _ in results] == ["created", "create"]
        sales = MemoryNode.objects.get(slug="sales")
        assert (sales.description, sales.summary) == ("Sales", "Start from factsecondary.")
        mem = Memory.objects.get(name="tls")
        assert (mem.node.path, mem.kind) == ("sales/secondary", "metric")
