from django.apps import AppConfig
from django.core.exceptions import ImproperlyConfigured
from django.db import connections
from django.db.migrations.recorder import MigrationRecorder
from django.db.models.signals import pre_migrate


def check_database_history(*, using: str, **kwargs: object) -> None:
    recorder = MigrationRecorder(connections[using])
    if not recorder.has_table():
        return
    history = set(recorder.migration_qs.filter(app="ee").values_list("name", flat=True))
    if history and "0001_local_access" not in history:
        raise ImproperlyConfigured("Local access requires a new database or an existing local access installation.")


class LocalAccessConfig(AppConfig):
    name = "posthog.local_access"
    label = "ee"

    def ready(self) -> None:
        pre_migrate.connect(check_database_history, sender=self, dispatch_uid="local_access.check_database_history")
