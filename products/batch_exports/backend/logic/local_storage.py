from __future__ import annotations

import datetime as dt
import posixpath
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING
from urllib.parse import urlsplit
from uuid import UUID

from django.conf import settings
from django.core.exceptions import ImproperlyConfigured
from django.db import transaction
from django.db.models import Q
from django.utils.http import content_disposition_header

import aioboto3
from aiobotocore.config import AioConfig

from posthog.dataclasses import frozen
from posthog.storage import object_storage

from products.batch_exports.backend.facade import contracts
from products.batch_exports.backend.models.batch_export import BatchExportFileDownload, BatchExportRun

if TYPE_CHECKING:
    from types_aiobotocore_s3.client import S3Client


def local_exports_enabled() -> bool:
    return settings.SELF_MANAGED_LOCAL_FEATURES and not settings.EE_AVAILABLE


@frozen
class LocalDownloadStorage:
    bucket: str
    export_id: str
    run_id: str

    def __post_init__(self) -> None:
        if not (
            local_exports_enabled()
            and settings.OBJECT_STORAGE_ENABLED
            and settings.OBJECT_STORAGE_ENDPOINT
            and settings.OBJECT_STORAGE_ACCESS_KEY_ID
            and settings.OBJECT_STORAGE_SECRET_ACCESS_KEY
            and self.bucket
            and self.bucket == settings.OBJECT_STORAGE_BUCKET == settings.BATCH_EXPORTS_FILE_DOWNLOAD_BUCKET
            and self.bucket != settings.BATCH_EXPORT_INTERNAL_STAGING_BUCKET
        ):
            raise ImproperlyConfigured("Configure separate storage for batch export downloads and staging.")

    def validate_key(self, key: str) -> None:
        prefix = f"batch-exports/{UUID(str(self.export_id))}/{UUID(str(self.run_id))}/"
        if not key.startswith(prefix) or not posixpath.basename(key) or posixpath.normpath(key) != key:
            raise contracts.FileDownloadNotFoundError()

    @asynccontextmanager
    async def client(self) -> AsyncIterator[S3Client]:
        async with aioboto3.Session().client(
            "s3",
            endpoint_url=settings.OBJECT_STORAGE_ENDPOINT,
            region_name=settings.OBJECT_STORAGE_REGION,
            aws_access_key_id=settings.OBJECT_STORAGE_ACCESS_KEY_ID,
            aws_secret_access_key=settings.OBJECT_STORAGE_SECRET_ACCESS_KEY,
            config=AioConfig(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                proxies={},
                connect_timeout=5,
                read_timeout=120,
            ),
        ) as client:
            yield client

    @transaction.atomic
    def publish(self, team_id: int, files: dict[str, dt.datetime]) -> list[UUID]:
        run = (
            BatchExportRun.objects.select_for_update(of=("self",))
            .filter(
                Q(batch_export_on_demand_id=self.export_id, batch_export_on_demand__team_id=team_id)
                | Q(batch_export_id=self.export_id, batch_export__team_id=team_id)
            )
            .get(pk=self.run_id, status=BatchExportRun.Status.COMPLETED)
        )
        if not files and run.records_completed:
            raise contracts.InvalidFileDownloadRequestError("The export produced no downloadable files.")
        ids = []
        for key in sorted(files):
            self.validate_key(key)
            file, _ = BatchExportFileDownload.objects.get_or_create(
                team_id=team_id, batch_export_run=run, key=key, defaults={"expires_at": files[key]}
            )
            ids.append(file.pk)
        return ids

    def download_url(self, key: str, expiration: int) -> str:
        self.validate_key(key)
        if expiration < 1:
            raise contracts.InvalidFileDownloadRequestError("This file download has expired")
        url = object_storage.get_presigned_url(
            file_key=key,
            bucket=self.bucket,
            expiration=expiration,
            content_disposition=content_disposition_header(True, posixpath.basename(key)),
        )
        if url and settings.OBJECT_STORAGE_PUBLIC_ENDPOINT:
            public = urlsplit(settings.OBJECT_STORAGE_PUBLIC_ENDPOINT)
            signed = urlsplit(url)
            if (
                signed.scheme == public.scheme == "https"
                and signed.netloc == public.netloc
                and signed.path.startswith(f"{public.path.rstrip('/')}/{self.bucket}/")
            ):
                return url
        raise contracts.InvalidFileDownloadRequestError("Check the public download address for object storage.")
