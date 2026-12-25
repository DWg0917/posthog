from uuid import uuid4

from django.db import models
from django.db.models.functions import Lower


class Operator(models.Model):
    class Role(models.TextChoices):
        VIEW = "view", "只读"
        MANAGE = "manage", "运营管理"

    user = models.OneToOneField("posthog.User", primary_key=True, db_constraint=False, on_delete=models.CASCADE)
    role = models.CharField(max_length=12, choices=Role.choices)
    updated_at = models.DateTimeField(auto_now=True)


class Plan(models.Model):
    id = models.UUIDField(primary_key=True, default=uuid4, editable=False)
    name = models.CharField(max_length=64)
    features = models.JSONField(default=list)
    monthly_events = models.PositiveBigIntegerField(null=True)
    monthly_ai_calls = models.PositiveBigIntegerField(null=True)
    price_fen_per_million = models.PositiveBigIntegerField()
    archived = models.BooleanField(default=False)
    revision = models.PositiveIntegerField(default=1)
    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        constraints = [models.UniqueConstraint(Lower("name"), name="platform_unique_plan_name")]

    def __str__(self) -> str:
        return self.name


class Account(models.Model):
    organization = models.OneToOneField(
        "posthog.Organization",
        primary_key=True,
        db_constraint=False,
        on_delete=models.CASCADE,
        related_name="platform_account",
    )
    plan = models.ForeignKey(Plan, null=True, on_delete=models.PROTECT, related_name="accounts")
    starts_on = models.DateField(null=True)
    ends_on = models.DateField(null=True, db_index=True)
    cancelled_at = models.DateTimeField(null=True)
    ai_enabled = models.BooleanField(default=True)
    ai_route = models.CharField(max_length=120, blank=True)
    ai_limit = models.PositiveBigIntegerField(null=True)
    revision = models.PositiveIntegerField(default=0)
    updated_at = models.DateTimeField(auto_now=True)

    @property
    def renewable(self) -> bool:
        return (
            self.ends_on is not None and self.cancelled_at is None and self.plan is not None and not self.plan.archived
        )


class Rate(models.Model):
    account = models.ForeignKey(Account, on_delete=models.CASCADE, related_name="rates")
    month = models.DateField()
    price_fen_per_million = models.PositiveBigIntegerField()

    class Meta:
        constraints = [models.UniqueConstraint(fields=["account", "month"], name="platform_one_price_per_month")]


class Usage(models.Model):
    organization = models.ForeignKey(
        "posthog.Organization", db_constraint=False, on_delete=models.CASCADE, related_name="platform_usage"
    )
    month = models.DateField()
    events = models.PositiveBigIntegerField(null=True)
    events_by_team = models.JSONField(default=dict)
    refreshed_at = models.DateTimeField(null=True)
    ai_calls = models.PositiveBigIntegerField(default=0)

    class Meta:
        constraints = [models.UniqueConstraint(fields=["month", "organization"], name="platform_org_month")]


class AlertPolicy(models.Model):
    id = models.PositiveSmallIntegerField(primary_key=True, default=1, editable=False)
    usage_percent = models.PositiveSmallIntegerField(default=80)
    expiry_days = models.PositiveSmallIntegerField(default=7)
    revision = models.PositiveIntegerField(default=0)


class AuditEntry(models.Model):
    request_id = models.UUIDField(unique=True, default=uuid4)
    actor_id = models.BigIntegerField(null=True)
    organization_id = models.UUIDField(null=True, db_index=True)
    target = models.CharField(max_length=100)
    operation = models.CharField(max_length=48, db_index=True)
    before = models.JSONField(default=dict)
    after = models.JSONField(default=dict)
    reason = models.CharField(max_length=240)
    created_at = models.DateTimeField(auto_now_add=True, db_index=True)
