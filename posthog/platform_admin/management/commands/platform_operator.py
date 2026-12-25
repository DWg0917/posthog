from typing import Any

from django.core.management.base import BaseCommand, CommandError, CommandParser
from django.db import transaction

from posthog.models import User
from posthog.platform_admin.models import AuditEntry, Operator
from posthog.platform_admin.runtime import enabled


class Command(BaseCommand):
    help = "Grant or revoke access to the self-managed operations console for an existing account."

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument("--user-id", type=int, required=True)
        parser.add_argument("--role", choices=[*Operator.Role.values, "off"], required=True)
        parser.add_argument("--reason", required=True)

    @transaction.atomic
    def handle(self, *args: object, **options: Any) -> None:
        reason = options["reason"].strip()
        if not enabled() or not 2 <= len(reason) <= 240:
            raise CommandError("Use the self-managed installation and supply a reason of 2 to 240 characters.")
        user_id = options["user_id"]
        role = options["role"]
        if role != "off" and not User.objects.filter(pk=user_id, is_active=True).exists():
            raise CommandError("No active user with this ID.")
        current = Operator.objects.select_for_update().filter(user_id=user_id).first()
        before = current.role if current else "off"
        if role == before:
            self.stdout.write("Role unchanged.")
            return
        if role == "off":
            Operator.objects.filter(user_id=user_id).delete()
        elif current:
            current.role = role
            current.save()
        else:
            Operator.objects.create(user_id=user_id, role=role)
        AuditEntry.objects.create(
            actor_id=None,
            target=f"User #{user_id}",
            operation="operator",
            reason=reason,
            before={"role": before},
            after={"role": role},
        )
        self.stdout.write(f"User #{user_id}: {before} -> {role}")
