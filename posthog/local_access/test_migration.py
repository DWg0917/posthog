from importlib import import_module

from unittest import TestCase, skipUnless

from django.apps import apps
from django.db import connection, models
from django.db.migrations import CreateModel, Migration
from django.db.migrations.loader import MigrationLoader
from django.test import TestCase as DatabaseTestCase


class LocalMigrationTest(TestCase):
    def test_downstream_dependencies_resolve_to_local_models(self):
        local = import_module("posthog.local_access.migrations.0001_local_access").Migration("0001_local_access", "ee")
        core = Migration(local.dependencies[0][1], "posthog")
        core.operations = [
            CreateModel(name=name, fields=[("id", models.AutoField(primary_key=True))])
            for name in ("User", "Team", "Organization", "OrganizationMembership")
        ]
        downstream = Migration("0002", "posthog")
        downstream.dependencies = local.replaces

        class Graph(MigrationLoader):
            def load_disk(self):
                self.disk_migrations = {(m.app_label, m.name): m for m in (local, core, downstream)}
                self.migrated_apps = {"ee", "posthog"}
                self.unmigrated_apps = set()

        graph = Graph(None)
        self.assertEqual(
            graph.graph.forwards_plan(("posthog", "0002")),
            [("posthog", core.name), ("ee", local.name), ("posthog", "0002")],
        )
        local_models = list(graph.project_state().apps.get_app_config("ee").get_models())
        self.assertEqual(
            {model.__name__ for model in local_models},
            {"Role", "RoleMembership", "OrganizationResourceAccess", "AccessControl"},
        )
        for model in local_models:
            self.assertEqual(model.check(), [])


@skipUnless(apps.is_installed("posthog.local_access"), "Requires the self-managed access application")
class DirectoryMigrationTest(DatabaseTestCase):
    def test_directory_migration_creates_only_the_missing_tables(self):
        loader = MigrationLoader(connection)
        node = ("ee", "0002_local_scim_tables")
        self.assertIn(("posthog", "1407_scimprovisioneduser_scimrequestlog"), loader.graph.forwards_plan(node))
        sql = "\n".join(loader.collect_sql([(loader.graph.nodes[node], False)]))
        self.assertEqual(sql.count("CREATE TABLE"), 2)
        for table in ("ee_scimprovisioneduser", "ee_scimrequestlog"):
            self.assertIn(f'CREATE TABLE "{table}"', sql)
        self.assertNotIn("DROP ", sql)
        self.assertNotIn('REFERENCES "posthog_user"', sql)
        for name in ("unique_user_identity_provider_config", "unique_user_organization_domain"):
            self.assertIn(name, sql)
