import json
from uuid import UUID

from django.conf import settings
from django.core.management.base import BaseCommand, CommandError
from django.utils import timezone

from posthog.entitlements.local_event_counts import count_events
from posthog.entitlements.local_usage import monthly_statement
from posthog.models import Organization, Team


class Command(BaseCommand):
    help = "Estimate monthly event charges for a self-managed organization in CNY."

    def add_arguments(self, parser):
        parser.add_argument("--organization", required=True, type=UUID)
        parser.add_argument("--month", required=True)
        parser.add_argument(
            "--price-fen-per-million", type=int, default=settings.SELF_MANAGED_EVENT_PRICE_FEN_PER_MILLION
        )

    def handle(self, *args, **options):
        if not settings.SELF_MANAGED_LOCAL_FEATURES or settings.EE_AVAILABLE or settings.CLOUD_DEPLOYMENT:
            raise CommandError("This command requires a self-managed installation with local access.")
        organization = options["organization"]
        if not Organization.objects.filter(pk=organization).exists():
            raise CommandError("Organization not found.")
        teams = Team.objects.filter(organization_id=organization).values_list("pk", flat=True)
        try:
            statement = monthly_statement(
                organization,
                teams,
                options["month"],
                options["price_fen_per_million"],
                count_events,
                now=timezone.now(),
            )
        except ValueError as error:
            raise CommandError(str(error)) from error
        self.stdout.write(json.dumps(statement, sort_keys=True))
