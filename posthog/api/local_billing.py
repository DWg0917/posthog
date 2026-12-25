from typing import Literal, cast

from django.utils import timezone

from drf_spectacular.utils import extend_schema, extend_schema_field, extend_schema_serializer
from pydantic import BaseModel, RootModel
from rest_framework import serializers, viewsets
from rest_framework.decorators import action
from rest_framework.exceptions import NotFound, ValidationError
from rest_framework.request import Request
from rest_framework.response import Response
from rest_framework.throttling import UserRateThrottle

from posthog.api.pagination import BoundedLimitOffsetPagination
from posthog.api.routing import TeamAndOrgViewSetMixin
from posthog.entitlements.local_usage import monthly_statement
from posthog.models import Team, User
from posthog.models.organization import ProductFeature
from posthog.models.project import Project
from posthog.permissions import OrganizationAdminReadPermissions

PRODUCTS = {
    "product_analytics": "Product analytics",
    "session_replay": "Session replay",
    "logs": "Logs and traces",
    "surveys": "Surveys",
    "feature_flags": "Feature flags",
    "error_tracking": "Error tracking",
    "pipeline_destinations": "Data pipelines",
    "platform_and_support": "Platform",
}


def feature_product(key: str) -> str:
    if key.startswith(("recordings_", "session_replay_", "replay_")):
        return "session_replay"
    if key == "logs_retention_30d":
        return "logs"
    if key.startswith("surveys_"):
        return "surveys"
    if key == "data_pipelines":
        return "pipeline_destinations"
    if key in {
        "group_analytics",
        "behavioral_cohort_filtering",
        "paths_advanced",
        "correlation_analysis",
        "ingestion_taxonomy",
        "toolbar_heatmaps",
    }:
        return "product_analytics"
    return "platform_and_support"


class LocalProduct(BaseModel):
    type: str
    name: str
    features: list[ProductFeature]
    usage_key: str | None = None
    headline: str | None = None
    description: str = "Included in this self-managed installation."
    screenshot_url: str | None = None
    docs_url: str = ""
    subscribed: bool = True
    tiered: bool = False
    percentage_usage: int = 0
    current_amount_usd_before_addons: str | None = None
    current_amount_usd: str | None = None
    usage_limit: int | None = None
    has_exceeded_limit: bool = False
    no_billing_limit: bool = True
    unit: str | None = None
    display_unit: str | None = None
    display_decimals: int | None = None
    display_divisor: int | None = None
    unit_amount_usd: str | None = None
    contact_support: bool = False
    inclusion_only: bool = True
    plans: tuple[()] = ()
    addons: tuple[()] = ()


class LocalProducts(RootModel[list[LocalProduct]]):
    pass


@extend_schema_serializer(many=False)
class LocalOverviewSerializer(serializers.Serializer):
    customer_id = serializers.CharField(allow_blank=True, default="")
    has_active_subscription = serializers.BooleanField(default=False)
    subscription_level = serializers.CharField(default="custom")
    billing_plan = serializers.CharField(allow_null=True, default=None)
    products = serializers.SerializerMethodField()

    @extend_schema_field(LocalProducts)
    def get_products(self, features: list[ProductFeature]) -> list[dict[str, object]]:
        return [
            LocalProduct(
                type=key, name=name, features=[f for f in features if feature_product(f["key"]) == key]
            ).model_dump(mode="json")
            for key, name in PRODUCTS.items()
        ]


class LocalBillingProjectSerializer(serializers.ModelSerializer):
    deleted = serializers.BooleanField(default=False, read_only=True)

    class Meta:
        model = Project
        fields = ["id", "name", "deleted"]
        read_only_fields = fields


class LocalProjectPagination(BoundedLimitOffsetPagination):
    default_limit = 1000
    max_limit = 1000


class StatementQuerySerializer(serializers.Serializer):
    month = serializers.RegexField(r"^[0-9]{4}-(?:0[1-9]|1[0-2])$", help_text="UTC month in YYYY-MM format.")


class LocalStatement(BaseModel):
    organization_id: str
    start: str
    end_exclusive: str
    events_by_team: dict[int, int]
    events: int
    price_fen_per_million: int
    amount_fen: int
    currency: Literal["CNY"]


class StatementThrottle(UserRateThrottle):
    rate = "6/min"
    scope = "local_statement"


class LocalBillingViewSet(TeamAndOrgViewSetMixin, viewsets.GenericViewSet):
    scope_object = "billing"
    serializer_class = LocalOverviewSerializer
    pagination_class = None

    @extend_schema(
        operation_id="local_billing_overview_retrieve",
        responses=LocalOverviewSerializer,
        description="List the products included in this installation.",
    )
    def list(self, request: Request, **kwargs: object) -> Response:
        features = self.organization.local_features()
        if features is None:
            raise NotFound()
        from posthog.platform_admin.runtime import enabled, policy_for

        catalog = self.get_serializer(features).data
        if enabled():
            from posthog.platform_admin.models import Account
            from posthog.platform_admin.rules import State

            account = Account.objects.select_related("plan").filter(organization=self.organization).first()
            if account and account.plan:
                catalog["billing_plan"] = account.plan.name
                catalog["has_active_subscription"] = policy_for(account, timezone.now().date()).state == State.ACTIVE
        return Response(catalog)

    @extend_schema(
        operation_id="local_billing_projects_list",
        responses=LocalBillingProjectSerializer(many=True),
        description="List the organization's projects visible to the current user.",
    )
    @action(detail=False, methods=["get"], pagination_class=LocalProjectPagination)
    def projects(self, request: Request, **kwargs: object) -> Response:
        if self.organization.local_features() is None:
            raise NotFound()
        visible = cast(User, request.user).teams.filter(organization_id=self.organization.id).order_by()
        projects = (
            Project.objects.filter(organization_id=self.organization.id, id__in=visible.values("project_id"))
            .order_by("id")
            .only("id", "name")
        )
        page = self.paginate_queryset(projects)
        return self.get_paginated_response(LocalBillingProjectSerializer(page, many=True).data)

    @extend_schema(
        operation_id="local_billing_statement_retrieve",
        parameters=[StatementQuerySerializer],
        responses=LocalStatement,
        description="Estimate monthly event costs for all projects in this organization. Requires an organization admin.",
    )
    @action(
        detail=False,
        methods=["get"],
        permission_classes=[OrganizationAdminReadPermissions],
        throttle_classes=[StatementThrottle],
    )
    def statement(self, request: Request, **kwargs: object) -> Response:
        from posthog.entitlements.local_event_counts import count_events  # noqa: PLC0415
        from posthog.platform_admin.runtime import event_rate

        if self.organization.local_features() is None:
            raise NotFound()
        query = StatementQuerySerializer(data=request.query_params)
        query.is_valid(raise_exception=True)
        teams = Team.objects.filter(organization_id=self.organization.id).values_list("pk", flat=True)
        try:
            result = monthly_statement(
                self.organization.id,
                teams,
                query.validated_data["month"],
                event_rate(self.organization.id, query.validated_data["month"]),
                count_events,
                now=timezone.now(),
            )
        except ValueError as error:
            raise ValidationError("Check the UTC month and the project usage data.") from error
        return Response(LocalStatement.model_validate(result).model_dump(mode="json"))
