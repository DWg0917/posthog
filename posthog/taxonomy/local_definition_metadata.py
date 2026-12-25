from typing import Any, ClassVar

from django.db import DEFAULT_DB_ALIAS, transaction
from django.utils import timezone

from rest_framework import serializers
from rest_framework.exceptions import NotFound

from posthog.api.shared import UserBasicSerializer
from posthog.api.tagged_item import BULK_UPDATE_TAGS_MAX_TAGS, TAG_NAME_MAX_LENGTH, TaggedItemSerializerMixin
from posthog.taxonomy.definition_metadata_view import attach_metadata_users, with_metadata

from products.event_definitions.backend.facade.api import get_definition_metadata, update_definition_metadata
from products.event_definitions.backend.facade.contracts import (
    DefinitionKind,
    DefinitionMetadata,
    DefinitionMetadataChange,
)

EDITED_FIELDS = ("description", "verified", "hidden", "verified_at", "verified_by", "updated_at", "updated_by")


class DefinitionListSerializer(serializers.ListSerializer):
    def to_representation(self, data):
        rows = list(data)
        attach_metadata_users(rows, team=self.context["get_team"]())
        for row in rows:
            row.description = row.description or ""
            row.hidden = bool(row.hidden)
            row.verified = bool(row.verified)
        return super().to_representation(rows)


class LocalDefinitionMixin(TaggedItemSerializerMixin):
    kind: ClassVar[DefinitionKind]
    definition_fields: ClassVar[tuple[str, ...]]
    description = serializers.CharField(max_length=10000, required=False, allow_blank=True, allow_null=True)
    verified = serializers.BooleanField(required=False)
    hidden = serializers.BooleanField(required=False)
    verified_at = serializers.DateTimeField(read_only=True, allow_null=True)
    verified_by = UserBasicSerializer(read_only=True, allow_null=True)
    updated_at = serializers.DateTimeField(read_only=True, allow_null=True)
    updated_by = UserBasicSerializer(read_only=True, allow_null=True)
    tags = serializers.ListField(
        child=serializers.CharField(max_length=TAG_NAME_MAX_LENGTH),
        max_length=BULK_UPDATE_TAGS_MAX_TAGS,
        required=False,
    )

    def _write(self, instance, data: dict[str, Any]):
        user_id = self.context["request"].user.pk
        fields = {
            key: data[key] for key in self.definition_fields if key in data and data[key] != getattr(instance, key)
        }
        if self.kind == "property" and "property_type" in data:
            numerical = data["property_type"] == "Numeric"
            if numerical != instance.is_numerical:
                fields["is_numerical"] = numerical
        cancel_deletion = self.kind == "event" and (data.get("verified") or data.get("hidden") is False)

        def change(before: DefinitionMetadata) -> DefinitionMetadataChange | None:
            metadata: dict[str, object] = {}
            for field in ("description", "verified", "hidden", "owner_id", "default_columns"):
                if field not in data:
                    continue
                value = data[field]
                if field == "default_columns" and value is not None:
                    value = tuple(value)
                if value != getattr(before, field):
                    metadata[field] = value
            if data.get("hidden") and before.verified:
                metadata["verified"] = False
            if data.get("verified") and before.hidden:
                metadata["hidden"] = False
            if "verified" in metadata:
                verifying = metadata["verified"]
                metadata["verified_by_id"] = user_id if verifying else None
                metadata["verified_at"] = timezone.now() if verifying else None
            if cancel_deletion and (before.hidden or instance.scheduled_deletion_at is not None):
                fields["scheduled_deletion_at"] = None
            if not metadata and not fields:
                return None
            return DefinitionMetadataChange(metadata=metadata, definition=fields)

        # The facade locks the definition before its metadata. Only patch fields owned by this
        # edit so ingestion can advance last_seen_at while an editor has the page open.
        written = update_definition_metadata(
            self.kind, [instance.pk], change, updated_by_id=user_id, update_definitions=bool(fields or cancel_deletion)
        )
        if written:
            metadata = written[0].after
            for field, value in fields.items():
                setattr(instance, field, value)
        else:
            metadata = get_definition_metadata(self.kind, [instance.pk], using=DEFAULT_DB_ALIAS).get(str(instance.pk))
            if metadata is None:
                raise NotFound()
        return with_metadata(self.kind, instance, metadata, team=self.context["get_team"]())

    @transaction.atomic
    def update(self, instance, validated_data: dict[str, Any]):
        instance = self._write(instance, validated_data)
        self._attempt_set_tags(validated_data.get("tags"), instance)
        return instance
