from datetime import timedelta
from uuid import uuid4

from unittest.mock import patch

from django.core.exceptions import ImproperlyConfigured
from django.test import SimpleTestCase, TestCase, override_settings
from django.utils import timezone

from posthog.models import User
from posthog.models.scoping import team_scope

from products.batch_exports.backend.facade import contracts
from products.batch_exports.backend.logic.local_storage import LocalDownloadStorage, local_exports_enabled
from products.batch_exports.backend.models.batch_export import (
    BatchExportDestination,
    BatchExportFileDownload,
    BatchExportOnDemand,
    BatchExportRun,
)
from products.batch_exports.backend.temporal.pipeline.internal_stage import (
    _get_s3_credentials,
    _get_s3_endpoint_url,
    get_s3_staging_folder,
)

_STORAGE_SETTINGS = {
    "SELF_MANAGED_LOCAL_FEATURES": True,
    "EE_AVAILABLE": False,
    "OBJECT_STORAGE_ENABLED": True,
    "OBJECT_STORAGE_ENDPOINT": "http://storage:8333",
    "OBJECT_STORAGE_PUBLIC_ENDPOINT": "https://analytics.example.com",
    "OBJECT_STORAGE_ACCESS_KEY_ID": "file-key",
    "OBJECT_STORAGE_SECRET_ACCESS_KEY": "file-secret",
    "OBJECT_STORAGE_BUCKET": "posthog-files",
    "BATCH_EXPORTS_FILE_DOWNLOAD_BUCKET": "posthog-files",
    "BATCH_EXPORT_INTERNAL_STAGING_BUCKET": "posthog-stage",
    "BATCH_EXPORT_OBJECT_STORAGE_ENDPOINT": "http://storage:8333",
    "BATCH_EXPORT_CLICKHOUSE_OBJECT_STORAGE_ENDPOINT": "http://127.0.0.1:18334",
    "BATCH_EXPORT_STAGE_ACCESS_KEY_ID": "stage-key",
    "BATCH_EXPORT_STAGE_SECRET_ACCESS_KEY": "stage-secret",
}


@override_settings(**_STORAGE_SETTINGS)
class LocalDownloadStorageTest(SimpleTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.export = str(uuid4())
        self.export_run = str(uuid4())
        self.store = LocalDownloadStorage(bucket="posthog-files", export_id=self.export, run_id=self.export_run)
        self.key = f"batch-exports/{self.export}/{self.export_run}/events.jsonl"
        self.signed = f"https://analytics.example.com/posthog-files/{self.key}?example"

    def test_worker_and_clickhouse_use_different_routes_to_the_same_staging_bucket(self):
        folder = get_s3_staging_folder(self.export, None, None, 1, self.export_run)
        self.assertEqual(folder.url, f"http://127.0.0.1:18334/posthog-stage/{folder.folder}")
        self.assertEqual(_get_s3_endpoint_url(), "http://storage:8333")
        pair = _get_s3_credentials()
        assert pair is not None
        self.assertEqual(pair.access_key_id, "stage-key")
        self.assertEqual(pair.secret_access_key, "stage-secret")

    def test_private_worker_cannot_fall_back_to_admin_or_instance_credentials(self):
        for field, value in (
            ("BATCH_EXPORT_STAGE_SECRET_ACCESS_KEY", "file-secret"),
            ("BATCH_EXPORT_STAGE_ACCESS_KEY_ID", None),
            ("BATCH_EXPORT_INTERNAL_STAGING_BUCKET", "posthog-files"),
            ("BATCH_EXPORT_INTERNAL_STAGING_BUCKET", "posthog"),
        ):
            with (
                self.subTest(field=field, value=value),
                override_settings(**{field: value}),
                self.assertRaises(ImproperlyConfigured),
            ):
                _get_s3_credentials()
        with (
            override_settings(BATCH_EXPORT_CLICKHOUSE_OBJECT_STORAGE_ENDPOINT=None),
            self.assertRaises(ImproperlyConfigured),
        ):
            get_s3_staging_folder(self.export, None, None, 1, self.export_run)

    def test_private_storage_cannot_be_selected_by_an_enterprise_or_standard_install(self):
        for flags in ({"SELF_MANAGED_LOCAL_FEATURES": False}, {"EE_AVAILABLE": True}):
            with self.subTest(flags=flags), override_settings(**flags):
                self.assertFalse(local_exports_enabled())
                with self.assertRaises(ImproperlyConfigured):
                    LocalDownloadStorage(bucket="posthog-files", export_id=self.export, run_id=self.export_run)

    @patch("products.batch_exports.backend.logic.local_storage.object_storage.get_presigned_url")
    def test_unrelated_and_expired_files_are_never_signed(self, sign):
        for key in (
            self.key.replace(self.export_run, str(uuid4())),
            self.key.replace(self.export, str(uuid4())),
            self.key.replace("events", "../events"),
        ):
            with self.subTest(key=key), self.assertRaises(contracts.FileDownloadNotFoundError):
                self.store.download_url(key, 60)
        with self.assertRaises(contracts.InvalidFileDownloadRequestError):
            self.store.download_url(self.key, 0)
        sign.assert_not_called()

    @patch("products.batch_exports.backend.logic.local_storage.object_storage.get_presigned_url")
    def test_urls_use_the_public_endpoint_with_an_attachment_and_remaining_lifetime(self, sign):
        sign.return_value = self.signed
        self.assertEqual(self.store.download_url(self.key, 31), self.signed)
        sign.assert_called_once_with(
            file_key=self.key,
            bucket="posthog-files",
            expiration=31,
            content_disposition='attachment; filename="events.jsonl"',
        )
        for invalid in (
            None,
            self.signed.replace("https", "http"),
            self.signed.replace("posthog-files", "posthog"),
            self.signed.replace("analytics.example.com", "storage:8333"),
        ):
            with self.subTest(url=invalid), self.assertRaises(contracts.InvalidFileDownloadRequestError):
                sign.return_value = invalid
                self.store.download_url(self.key, 60)


@override_settings(**_STORAGE_SETTINGS)
class TestLocalDownloadPublication(TestCase):
    @classmethod
    def setUpTestData(cls) -> None:
        super().setUpTestData()
        _, cls.team, _ = User.objects.bootstrap(
            organization_name="Example", email="downloads@example.com", password=None
        )
        destination = BatchExportDestination.objects.create(
            type=BatchExportDestination.Destination.FILE_DOWNLOAD, config={}
        )
        with team_scope(cls.team.id):
            export = BatchExportOnDemand.objects.create(team=cls.team, destination=destination)
        cls.export_run = BatchExportRun.objects.create(
            batch_export_on_demand=export, status=BatchExportRun.Status.COMPLETED, records_completed=3
        )
        cls.storage = LocalDownloadStorage(
            bucket="posthog-files", export_id=str(export.id), run_id=str(cls.export_run.id)
        )
        cls.key = f"batch-exports/{export.id}/{cls.export_run.id}/events.jsonl"

    def setUp(self) -> None:
        super().setUp()
        self.expiry = timezone.now() + timedelta(hours=2)
        self.rows = BatchExportFileDownload.objects.filter(team_id=self.team.id, batch_export_run=self.export_run)

    def test_retry_returns_the_same_file_ids_and_preserves_expiration(self):
        first = self.storage.publish(self.team.id, {self.key: self.expiry})
        second = self.storage.publish(self.team.id, {self.key: self.expiry + timedelta(hours=2)})
        self.assertEqual(first, second)
        self.assertEqual(self.rows.get().expires_at, self.expiry)

    def test_failure_on_a_later_key_does_not_expose_a_partial_download(self):
        with self.assertRaises(contracts.FileDownloadNotFoundError):
            self.storage.publish(self.team.id, {self.key: self.expiry, "wrong-prefix/other": self.expiry})
        self.assertFalse(self.rows.exists())

    def test_other_teams_and_incomplete_runs_cannot_publish_files(self):
        with self.assertRaises(BatchExportRun.DoesNotExist):
            self.storage.publish(self.team.id + 1, {self.key: self.expiry})
        self.export_run.status = BatchExportRun.Status.RUNNING
        self.export_run.save(update_fields=["status"])
        with self.assertRaises(BatchExportRun.DoesNotExist):
            self.storage.publish(self.team.id, {self.key: self.expiry})
        self.assertFalse(self.rows.exists())

    def test_nonempty_exports_require_files(self):
        with self.assertRaises(contracts.InvalidFileDownloadRequestError):
            self.storage.publish(self.team.id, {})
