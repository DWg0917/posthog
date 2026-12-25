from django.db import migrations
from django.db.migrations.operations.base import Operation


class CreateDirectoryTables(Operation):
    reversible = False

    def state_forwards(self, app_label, state):
        # Core migration 1407 already registers both models without creating their tables.
        pass

    def database_forwards(self, app_label, schema_editor, from_state, to_state):
        state = from_state.clone()
        # Keep Django's delete cascade without acquiring a write lock on the live user table.
        user = state.models["posthog", "scimprovisioneduser"].fields["user"].clone()
        user.db_constraint = False
        state.alter_field("posthog", "scimprovisioneduser", "user", user, preserve_default=True)
        for name in ("SCIMProvisionedUser", "SCIMRequestLog"):
            model = state.apps.get_model("posthog", name)
            if self.allow_migrate_model(schema_editor.connection.alias, model):
                schema_editor.create_model(model)

    def describe(self):
        return "Create the local directory provisioning and request log tables"


class Migration(migrations.Migration):
    dependencies = [
        ("ee", "0001_local_access"),
        ("posthog", "1407_scimprovisioneduser_scimrequestlog"),
    ]
    operations = [CreateDirectoryTables()]
