from rest_framework import serializers, viewsets
from rest_framework.permissions import IsAuthenticated

from posthog.api.routing import TeamAndOrgViewSetMixin
from posthog.api.shared import UserBasicSerializer
from posthog.permissions import AccessControlPermission, is_service_auth

from products.access_control.backend.presentation.access_control import (
    AccessControlViewSetMixin,
    UserAccessControlSerializerMixin,
)
from products.approvals.backend.decorators import approval_gate
from products.approvals.backend.presentation.mixins import ApprovalHandlingMixin
from products.experiments.backend.facade.api import change_holdout, get_holdout_revision
from products.experiments.backend.facade.contracts import HoldoutEdit
from products.experiments.backend.models.experiment import ExperimentHoldout


def _expected_revision(instance):
    current = get_holdout_revision(team_id=instance.team_id, holdout_id=instance.id)
    if current is None or current.updated_at != instance.updated_at:
        raise serializers.ValidationError("This holdout changed. Refresh and try again.")
    return current


class ExperimentHoldoutSerializer(UserAccessControlSerializerMixin, serializers.ModelSerializer):
    created_by = UserBasicSerializer(read_only=True)
    filters = serializers.JSONField(required=True)

    class Meta:
        model = ExperimentHoldout
        fields = ("id", "name", "description", "filters", "created_by", "created_at", "updated_at", "user_access_level")
        read_only_fields = ("id", "created_at", "updated_at")

    def validate_filters(self, value):
        if not isinstance(value, list) or len(value) != 1 or not isinstance(value[0], dict):
            raise serializers.ValidationError("Provide one holdout group.")
        group = value[0]
        if group.get("properties", []) != [] or group.keys() - {"properties", "rollout_percentage"}:
            raise serializers.ValidationError("Holdouts support a percentage only.")
        percentage = group.get("rollout_percentage")
        if isinstance(percentage, bool) or not isinstance(percentage, (int, float)) or not 0 <= percentage <= 100:
            raise serializers.ValidationError("Enter a percentage between 0 and 100.")
        return [{"properties": [], "rollout_percentage": percentage}]

    @approval_gate("experiment_holdout.update")
    def update(self, instance, validated_data):
        edit = HoldoutEdit(
            fields_set=frozenset(validated_data),
            name=validated_data.get("name", ""),
            description=validated_data.get("description"),
            exclusion_percentage=validated_data["filters"][0]["rollout_percentage"]
            if "filters" in validated_data
            else None,
        )
        change_holdout(
            team=instance.team, user=self.context["request"].user, expected=_expected_revision(instance), edit=edit
        )
        instance.refresh_from_db()
        return instance


class ExperimentHoldoutViewSet(
    ApprovalHandlingMixin, TeamAndOrgViewSetMixin, AccessControlViewSetMixin, viewsets.ModelViewSet
):
    scope_object = "experiment_holdout"
    permission_classes = [IsAuthenticated, AccessControlPermission]
    serializer_class = ExperimentHoldoutSerializer
    queryset = ExperimentHoldout.objects.select_related("created_by").order_by("-created_at", "-pk")

    def safely_get_queryset(self, queryset):
        return queryset.filter(team_id=self.team_id)

    def perform_create(self, serializer):
        serializer.save(team_id=self.team_id, created_by=None if is_service_auth(self.request) else self.request.user)

    @approval_gate("experiment_holdout.delete")
    def destroy(self, request, *args, **kwargs):
        return super().destroy(request, *args, **kwargs)

    def perform_destroy(self, instance):
        change_holdout(team=instance.team, user=self.request.user, expected=_expected_revision(instance), edit=None)
