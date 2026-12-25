from collections.abc import Callable, Iterable
from datetime import UTC, datetime, timedelta
from uuid import UUID


def monthly_charge(events: int, price_fen_per_million: int) -> int:
    return (events * price_fen_per_million + 500_000) // 1_000_000


def monthly_statement(
    organization: UUID,
    team_ids: Iterable[int],
    month: str,
    price_fen_per_million: int,
    count_events: Callable[[tuple[int, ...], datetime, datetime], Iterable[tuple[int, int]]],
    *,
    now: datetime,
) -> dict[str, object]:
    start = datetime.strptime(month, "%Y-%m").replace(tzinfo=UTC)
    if start.strftime("%Y-%m") != month or start >= now:
        raise ValueError("Choose a past or current month in YYYY-MM format.")
    if price_fen_per_million < 0:
        raise ValueError("The event price cannot be negative.")
    end = min((start + timedelta(days=32)).replace(day=1), now.astimezone(UTC))
    teams = tuple(sorted(set(team_ids)))
    totals = dict.fromkeys(teams, 0)
    day = start
    while teams and day < end:
        until = min(day + timedelta(days=1), end)
        seen: set[int] = set()
        for team, count in count_events(teams, day, until):
            if team not in totals or team in seen or type(count) is not int or count < 0:
                raise ValueError("Invalid project usage. No statement generated.")
            seen.add(team)
            totals[team] += count
        day = until
    events = sum(totals.values())
    return {
        "organization_id": str(organization),
        "start": start.isoformat(),
        "end_exclusive": end.isoformat(),
        "events_by_team": totals,
        "events": events,
        "price_fen_per_million": price_fen_per_million,
        "amount_fen": monthly_charge(events, price_fen_per_million),
        "currency": "CNY",
    }
