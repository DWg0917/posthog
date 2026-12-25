from django.db import migrations, models

from posthog.uuidt import UUIDT


def _uuid_field():
    return models.UUIDField(default=UUIDT, editable=False, primary_key=True, serialize=False)


def _created_by():
    return models.ForeignKey("posthog.User", on_delete=models.SET_NULL, null=True)


def _access_level():
    return models.PositiveSmallIntegerField(default=37, choices=[(21, "Can only view"), (37, "Can always edit")])


class Migration(migrations.Migration):
    initial = True
    dependencies = [("posthog", "0001_squash_2026_11_02_initial")]
    replaces = [
        ("ee", "0001_squash_2026_11_02_initial"),
        ("ee", "0014_roles_memberships_and_resource_access"),
        ("ee", "0028_alter_conversation_type"),
        ("ee", "0037_add_conversation_approval_decisions"),
        ("ee", "0041_migrate_dashboards_models"),
        ("ee", "0046_migrate_cdp_models"),
        ("ee", "0047_migrate_ai_observability_models"),
        ("ee", "0049_migrate_posthog_ai_models"),
        ("ee", "0059_scimprovisioneduser_unique_config"),
        ("ee", "0061_squash_2026_09_07_finalize_fks"),
        ("ee", "0063_scim_provisioned_user_config_set_null"),
        ("ee", "0064_split_identity_provider_config_scopes"),
        ("ee", "0066_remove_dashboardprivilege"),
        ("ee", "0067_remove_scimrequestlog_identity_provider_config_and_more"),
        ("ee", "0069_squash_2026_11_02_finalize_fks"),
        ("ee", "0070_squash_2026_11_02_schema_addons"),
    ]
    operations = [
        migrations.CreateModel(
            name="Role",
            fields=[
                ("id", _uuid_field()),
                ("name", models.CharField(max_length=200)),
                (
                    "organization_access_level",
                    models.SmallIntegerField(null=True, blank=True, choices=[(8, "administrator")]),
                ),
                (
                    "organization",
                    models.ForeignKey(
                        "posthog.Organization",
                        on_delete=models.CASCADE,
                        related_name="roles",
                        related_query_name="role",
                    ),
                ),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                (
                    "created_by",
                    models.ForeignKey(
                        "posthog.User",
                        on_delete=models.SET_NULL,
                        null=True,
                        related_name="roles",
                        related_query_name="role",
                    ),
                ),
                ("feature_flags_access_level", _access_level()),
            ],
            options={
                "constraints": [
                    models.UniqueConstraint(fields=["organization", "name"], name="unique_role_name"),
                    models.CheckConstraint(
                        condition=models.Q(organization_access_level__isnull=True)
                        | models.Q(organization_access_level=8),
                        name="role_org_access_level_admin_or_null",
                    ),
                ]
            },
        ),
        migrations.CreateModel(
            name="RoleMembership",
            fields=[
                ("id", _uuid_field()),
                (
                    "role",
                    models.ForeignKey(
                        "ee.Role", on_delete=models.CASCADE, related_name="roles", related_query_name="role"
                    ),
                ),
                (
                    "user",
                    models.ForeignKey(
                        "posthog.User",
                        on_delete=models.CASCADE,
                        related_name="role_memberships",
                        related_query_name="role_membership",
                    ),
                ),
                (
                    "organization_member",
                    models.ForeignKey(
                        "posthog.OrganizationMembership",
                        on_delete=models.CASCADE,
                        related_name="role_memberships",
                        related_query_name="role_membership",
                        null=True,
                    ),
                ),
                ("joined_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
            ],
            options={"constraints": [models.UniqueConstraint(fields=["role", "user"], name="unique_user_and_role")]},
        ),
        migrations.AddField(
            model_name="role", name="members", field=models.ManyToManyField("posthog.User", through="ee.RoleMembership")
        ),
        migrations.CreateModel(
            name="OrganizationResourceAccess",
            fields=[
                ("id", models.AutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                (
                    "resource",
                    models.CharField(
                        max_length=32,
                        choices=[
                            (name, name)
                            for name in (
                                "feature flags",
                                "experiments",
                                "cohorts",
                                "data management",
                                "session recordings",
                                "insights",
                                "dashboards",
                            )
                        ],
                    ),
                ),
                ("access_level", _access_level()),
                (
                    "organization",
                    models.ForeignKey("posthog.Organization", on_delete=models.CASCADE, related_name="resource_access"),
                ),
                ("created_by", _created_by()),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
            ],
            options={
                "constraints": [
                    models.UniqueConstraint(
                        fields=["organization", "resource"], name="unique resource per organization"
                    )
                ]
            },
        ),
        migrations.CreateModel(
            name="AccessControl",
            fields=[
                ("id", _uuid_field()),
                (
                    "team",
                    models.ForeignKey(
                        "posthog.Team",
                        on_delete=models.CASCADE,
                        related_name="access_controls",
                        related_query_name="access_controls",
                    ),
                ),
                ("access_level", models.CharField(max_length=32)),
                ("resource", models.CharField(max_length=32)),
                ("resource_id", models.CharField(max_length=36, null=True)),
                (
                    "organization_member",
                    models.ForeignKey(
                        "posthog.OrganizationMembership",
                        on_delete=models.CASCADE,
                        related_name="access_controls",
                        related_query_name="access_controls",
                        null=True,
                    ),
                ),
                (
                    "role",
                    models.ForeignKey(
                        "ee.Role",
                        on_delete=models.CASCADE,
                        related_name="access_controls",
                        related_query_name="access_controls",
                        null=True,
                    ),
                ),
                ("created_by", _created_by()),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
            ],
            options={
                "constraints": [
                    models.UniqueConstraint(
                        fields=["resource", "resource_id", "team", "organization_member", "role"],
                        name="unique resource per target",
                    )
                ]
            },
        ),
    ]
