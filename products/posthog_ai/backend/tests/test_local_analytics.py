import json
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4
from zoneinfo import ZoneInfo

from unittest.mock import Mock, patch

from django.test import SimpleTestCase, TestCase

from asgiref.sync import async_to_sync

from posthog.clickhouse.workload import Workload
from posthog.models import User

from products.access_control.backend.facade.user_access_control import UserAccessControl
from products.posthog_ai.backend.services.local_analytics import (
    COUNTS,
    PERIOD_COUNTS,
    InvalidEventRequest,
    event_report,
    is_event_request,
    parse_request,
)
from products.posthog_ai.backend.services.local_chat import _generate, _prompt, begin_turn, chat_events

MODULE = "products.posthog_ai.backend.services.local_analytics"
CHAT = "products.posthog_ai.backend.services.local_chat"


class TestAggregateRequests(SimpleTestCase):
    def test_only_explicit_commands_can_request_model_analysis(self):
        self.assertFalse(is_event_request("Explain /events 3d"))
        self.assertEqual(parse_request("/events").days, 7)
        self.assertIsNone(parse_request(" /events 2d user joined").question)
        self.assertEqual(parse_request(" /events 2d user joined").event, "user joined")
        q = parse_request("/分析 31天 $pageview\n比较走势")
        self.assertEqual(q.question, "比较走势")
        self.assertTrue(q.chinese)
        self.assertEqual(q.days, 31)
        for command in (
            "/events 0d",
            "/events 32d",
            "/events 2d\nunsafe",
            "/analyze 7d",
            "/事件 7天 " + "x" * 201,
            "/events?team_id=3",
        ):
            with self.subTest(command=command), self.assertRaises(InvalidEventRequest):
                self.assertTrue(is_event_request(command))
                parse_request(command)

    def test_natural_requests_are_local_and_filter_only_an_explicit_name(self):
        for text, days, name, compare in [
            ("最近7天的事件趋势", 7, None, False),
            ("请帮我查看过去 3 天的“account created”事件数", 3, "account created", False),
            ("对比近 7 天的事件量", 7, None, True),
            ("Show me daily event counts for the last 2 days", 2, None, False),
            ('Compare event counts over the last 5 days for "$pageview"', 5, "$pageview", True),
            ("/compare 1d customer joined", 1, "customer joined", True),
            ("/对比 2天 购买", 2, "购买", True),
        ]:
            with self.subTest(text=text):
                self.assertTrue(is_event_request(text))
                request = parse_request(text)
                self.assertEqual(
                    (request.days, request.event, request.compare, request.question), (days, name, compare, None)
                )
        for text in ("Please explain how to compare event counts", "最近7天的天气", "教我怎么看最近7天的事件量"):
            self.assertFalse(is_event_request(text))
        for text in (
            "最近0天的事件趋势",
            "对比近32天的事件量",
            "近7天的事件量\nshare it",
            "/compare\nsend",
            "/对比分析 1天",
        ):
            with self.subTest(text=text), self.assertRaises(InvalidEventRequest):
                self.assertTrue(is_event_request(text))
                parse_request(text)

    def test_comparison_uses_complete_local_periods_and_counts_ids_once_per_period(self):
        team = SimpleNamespace(timezone_info=ZoneInfo("America/New_York"))
        now = datetime(2026, 3, 10, 9, 30, tzinfo=UTC)
        request = parse_request("/对比分析 2天 customer's cart\n对比变化")
        with patch(MODULE + ".timezone.now", return_value=now), patch(MODULE + ".execute_hogql_query") as execute:
            execute.return_value = SimpleNamespace(
                error=None, hasMore=False, results=[("current", 15, 2), ("previous", 10, 4)]
            )
            result = event_report(team=team, user=Mock(), access=Mock(), request=request)
        self.assertEqual(execute.call_count, 1)
        self.assertEqual(execute.call_args.args, (PERIOD_COUNTS,))
        params = execute.call_args.kwargs["placeholders"]
        self.assertEqual(params["start"].value.isoformat(), "2026-03-06T00:00:00-05:00")
        self.assertEqual(params["split"].value.isoformat(), "2026-03-08T00:00:00-05:00")
        self.assertEqual(params["stop"].value.isoformat(), "2026-03-10T00:00:00-04:00")
        self.assertEqual(params["event_name"].value, "customer's cart")
        self.assertIn("| 2026-03-06 – 2026-03-07 | 10 | 4 |", result.render(request))
        self.assertIn("| 变化 | +5 (+50.0%) | -2 (-50.0%) |", result.render(request))
        self.assertEqual(request.question, "对比变化")
        prompt = json.dumps(result.prompt(request.question or ""), ensure_ascii=False)
        self.assertIn("2026-03-08,2026-03-09,15,2", prompt)
        self.assertIn("对比变化", prompt)
        self.assertNotIn("customer", prompt)

    def test_zero_baseline_does_not_report_a_percentage_and_malformed_periods_fail_closed(self):
        team = SimpleNamespace(timezone_info=ZoneInfo("UTC"))
        request = parse_request("/analyze-compare 1d\nExplain")
        with patch(MODULE + ".execute_hogql_query") as execute:
            execute.return_value = SimpleNamespace(error=None, hasMore=False, results=[("current", 12, 1)])
            report = event_report(team=team, user=Mock(), access=Mock(), request=request)
            self.assertIn("| Change | +12 | +1 |", report.render(request))
            self.assertNotIn("%", report.render(request))
            for rows in [[("prior", 3, 1)], [("previous", 2, 1)] * 2, [("current", 2, 3)]]:
                execute.return_value = SimpleNamespace(error=None, hasMore=False, results=rows)
                with self.subTest(rows=rows), self.assertRaises(ValueError):
                    event_report(team=team, user=Mock(), access=Mock(), request=request)

    def test_ordinary_turn_never_replays_earlier_reports_even_after_failed_queries(self):
        messages = [
            {"type": "human", "content": "hello"},
            {"type": "ai", "content": "greeting"},
            {"type": "human", "content": " /事件 2天 private event"},
            {"type": "ai", "content": "private metric"},
            {"type": "human", "content": "/analyze 2d\nprivate question"},
            {"type": "ai", "content": "private interpretation"},
            {"type": "human", "content": "/events 0d private input"},
            {"type": "ai/failure", "content": "help"},
            {"type": "human", "content": "对比最近7天的“private”事件量"},
            {"type": "ai", "content": "private period counts"},
            {"type": "human", "content": "/analyze-compare 2d\nprivate question"},
            {"type": "ai", "content": "private answer"},
            {"type": "human", "content": "next"},
        ]
        prompt = _prompt(messages)
        self.assertNotIn("private", json.dumps(prompt))
        self.assertEqual([m["content"] for m in prompt[1:]], ["hello", "greeting", "next"])

    def test_timezone_boundaries_missing_days_and_prompt_minimization(self):
        team = SimpleNamespace(timezone_info=ZoneInfo("Asia/Shanghai"))
        access = Mock()
        user = Mock()
        now = datetime(2026, 1, 1, 17, 30, tzinfo=UTC)
        command = parse_request("/analyze 2d customer's item\nWhat changed?")
        with patch(MODULE + ".timezone.now", return_value=now), patch(MODULE + ".execute_hogql_query") as execute:
            execute.return_value = SimpleNamespace(error=None, hasMore=False, results=[("2026-01-02", 13, 4)])
            result = event_report(team=team, user=user, access=access, request=command)
        access.check_access_level_for_resource.assert_called_once_with("query", "viewer")
        args, kwargs = execute.call_args
        self.assertEqual(args, (COUNTS,))
        self.assertIs(kwargs["team"], team)
        self.assertIs(kwargs["user"], user)
        self.assertIs(kwargs["user_access_control"], access)
        self.assertEqual(kwargs["workload"], Workload.ONLINE)
        params = kwargs["placeholders"]
        self.assertEqual(params["start"].value.isoformat(), "2026-01-01T00:00:00+08:00")
        self.assertEqual(params["stop"].value, now)
        self.assertEqual(params["event_name"].value, "customer's item")
        self.assertFalse(params["all_events"].value)
        self.assertEqual([(r.count, r.identifiers) for r in result.rows], [(0, 0), (13, 4)])
        self.assertIn("| 2026-01-01 | 0 | 0 |", result.render(command))
        prompt = json.dumps(result.prompt("What changed?"))
        self.assertIn("2026-01-02,13,4", prompt)
        self.assertIn("What changed?", prompt)
        self.assertNotIn("customer", prompt)

    def test_missing_permission_and_incomplete_results_never_produce_a_report(self):
        team = SimpleNamespace(timezone_info=ZoneInfo("UTC"))
        access = Mock()
        access.check_access_level_for_resource.return_value = False
        user = Mock()
        request = parse_request("/events 1d")
        with patch(MODULE + ".execute_hogql_query") as execute:
            with self.assertRaises(PermissionError):
                event_report(team=team, user=user, access=access, request=request)
            execute.assert_not_called()
            access.check_access_level_for_resource.return_value = True
            day = datetime.now(UTC).date().isoformat()
            for results, incomplete in [
                ([], True),
                ([(day, 1, 2)], False),
                ([(day, 3.5, 2)], False),
                ([(day, 1, False)], False),
                ([(day, 3, 2), (day, 1, 1)], False),
            ]:
                execute.return_value = SimpleNamespace(error=None, hasMore=incomplete, results=results)
                with self.subTest(rows=results), self.assertRaises(ValueError):
                    event_report(team=team, user=user, access=access, request=request)


class TestProjectReport(TestCase):
    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        cls.organization, cls.team, cls.user = User.objects.bootstrap(
            organization_name="Example", email="analyst@example.com", password=None
        )

    def send(self, content: str) -> dict:
        chat, turn = begin_turn(
            team_id=self.team.id, user_id=self.user.id, conversation_id=uuid4(), trace_id=uuid4(), content=content
        )
        assert turn is not None

        async def run():
            return [frame async for frame in _generate(turn, chat.messages_json)]

        chunks = async_to_sync(run)()
        self.assertEqual(len(chunks), 1)
        chat.refresh_from_db()
        self.assertEqual(chat.status, "idle")
        return chat.messages_json[-1]

    def test_local_report_runs_as_the_caller_without_contacting_a_provider(self):
        with patch(CHAT + ".build_async_openai_client") as model, patch(MODULE + ".execute_hogql_query") as execute:
            execute.return_value = SimpleNamespace(error=None, hasMore=False, results=[])
            message = self.send("/事件 1天 example")
            self.assertEqual(message["type"], "ai")
            self.assertIn("| 0 | 0 |", message["content"])
            self.assertEqual(execute.call_args.kwargs["user"], self.user)
            self.assertEqual(execute.call_args.kwargs["team"], self.team)
            model.assert_not_called()

    def test_chinese_comparison_stays_local(self):
        with patch(CHAT + ".build_async_openai_client") as model, patch(MODULE + ".execute_hogql_query") as execute:
            execute.return_value = SimpleNamespace(error=None, hasMore=False, results=[("current", 9, 2)])
            message = self.send("对比最近7天的事件量")
            self.assertEqual(message["type"], "ai")
            self.assertIn("| 变化 | +9 | +2 |", message["content"])
            model.assert_not_called()

    def test_revoking_ai_approval_during_a_local_query_discards_the_report(self):
        self.assert_revoked("/events 1d", revoke_approval=True)

    def test_revoking_query_permission_during_analysis_blocks_model_access(self):
        self.assert_revoked("/analyze 1d\nSummarize", revoke_approval=False)

    def assert_revoked(self, header: str, *, revoke_approval: bool) -> None:
        chat, turn = begin_turn(
            team_id=self.team.id, user_id=self.user.id, conversation_id=uuid4(), trace_id=uuid4(), content=header
        )
        assert turn is not None
        access = Mock(return_value=True)

        def revoke(*args, **kwargs):
            if revoke_approval:
                self.organization.is_ai_data_processing_approved = False
                self.organization.save(update_fields=["is_ai_data_processing_approved"])
            else:
                access.return_value = False
            day = kwargs["placeholders"]["stop"].value.date().isoformat()
            return SimpleNamespace(error=None, hasMore=False, results=[(day, 123456, 12345)])

        async def run():
            return b"".join([frame async for frame in chat_events(chat, {}, turn)])

        with (
            patch(CHAT + ".build_async_openai_client") as model,
            patch(MODULE + ".execute_hogql_query", side_effect=revoke) as execute,
            patch.object(UserAccessControl, "check_access_level_for_resource", access),
        ):
            frames = async_to_sync(run)()
            execute.assert_called_once()
            model.assert_not_called()
            chat.refresh_from_db()
            self.assertEqual(chat.status, "idle")
            self.assertEqual(chat.messages_json[-1]["type"], "ai/failure")
            self.assertNotIn(b"123,456", frames)
            self.assertNotIn("123,456", json.dumps(chat.messages_json))

    def test_query_access_denied_before_any_data_or_model_request(self):
        with (
            patch(CHAT + ".build_async_openai_client") as model,
            patch(MODULE + ".execute_hogql_query") as execute,
            patch.object(UserAccessControl, "check_access_level_for_resource", return_value=False),
        ):
            message = self.send("/analyze 3d\nSummarize")
            self.assertEqual(message["type"], "ai/failure")
            execute.assert_not_called()
            model.assert_not_called()
