from datetime import datetime
from typing import Any
from uuid import UUID

from django.core.management.base import BaseCommand, CommandError, CommandParser
from django.utils import timezone

from posthog.models import Organization
from posthog.platform_admin.runtime import enabled
from posthog.platform_admin.usage import refresh_usage


class Command(BaseCommand):
    help = (
        "Refresh retained event counts for the platform console. Does not send invoices or contact billing providers."
    )

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument("--month", help="UTC month, YYYY-MM. Defaults to this month.")
        selection = parser.add_mutually_exclusive_group(required=True)
        selection.add_argument("--organization", type=UUID)
        selection.add_argument("--all", action="store_true")

    def handle(self, *args: object, **options: Any) -> None:
        if not enabled():
            raise CommandError("The self-managed console is disabled.")
        period = options["month"] or timezone.now().strftime("%Y-%m")
        try:
            month = datetime.strptime(period, "%Y-%m").date()
        except ValueError as error:
            raise CommandError("Specify a month in YYYY-MM format.") from error
        if month.year < 2000 or month > timezone.now().date() or month.strftime("%Y-%m") != period:
            raise CommandError("Choose a month from January 2000 through the current UTC month.")
        orgs = Organization.objects.filter(is_pending_deletion=False).order_by("pk")
        if options["organization"]:
            orgs = orgs.filter(pk=options["organization"])
        if not orgs.exists():
            raise CommandError("Organization not found.")
        failures = 0
        for org in orgs.iterator(chunk_size=100):
            try:
                usage = refresh_usage(org, month, actor_id=None)
                self.stdout.write(f"{org.pk} {period} events={usage.events} ai_calls={usage.ai_calls}")
            except Exception as error:
                failures += 1
                self.stderr.write(f"{org.pk} {period} refresh failed: {type(error).__name__}")
        if failures:
            raise CommandError(f"Refresh failed for {failures} organizations.")
