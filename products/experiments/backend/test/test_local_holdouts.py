from uuid import uuid4

from django.test import SimpleTestCase, TestCase, override_settings

from rest_framework.exceptions import ValidationError

from posthog.api.utils import ServiceRequest
from posthog.models import User
from posthog.models.scoping import team_scope

from products.approvals.backend.actions.experiment_holdouts import UpdateExperimentHoldoutAction
from products.approvals.backend.exceptions import ApprovalRequired, PreconditionFailed
from products.approvals.backend.models import ApprovalPolicy, ChangeRequest
from products.approvals.backend.services import ChangeRequestService
from products.experiments.backend.facade.api import change_holdout, get_holdout_revision
from products.experiments.backend.facade.contracts import HoldoutEdit
from products.experiments.backend.models.experiment import Experiment, ExperimentHoldout
from products.experiments.backend.presentation.local_holdouts import (
    ExperimentHoldoutSerializer,
    ExperimentHoldoutViewSet,
)
from products.feature_flags.backend.models.feature_flag import FeatureFlag


class TestLocalHoldoutSerializer(SimpleTestCase):
    def test_normalizes_percentage_and_ignores_client_identity(self):
        for value in (0, 0.01, 100):
            with self.subTest(value=value):
                serializer = ExperimentHoldoutSerializer(
                    data={"name": "Control", "filters": [{"rollout_percentage": value}], "team": 1, "created_by": 2}
                )
                self.assertTrue(serializer.is_valid(), serializer.errors)
                self.assertEqual(
                    serializer.validated_data,
                    {"name": "Control", "filters": [{"rollout_percentage": value, "properties": []}]},
                )

    def test_rejects_invalid_or_unsupported_groups(self):
        group = {"rollout_percentage": 5}
        for filters in (
            [],
            [{}],
            [group, group],
            [{**group, "properties": [{}]}],
            *([{"rollout_percentage": n}] for n in (False, None, -1, 101, "10", float("nan"))),
        ):
            with self.subTest(filters=filters):
                serializer = ExperimentHoldoutSerializer(data={"name": "Control", "filters": filters})
                self.assertFalse(serializer.is_valid())
                self.assertIn("filters", serializer.errors)

    def test_partial_rename_preserves_filters(self):
        serializer = ExperimentHoldoutSerializer(data={"name": "Renamed"}, partial=True)
        self.assertTrue(serializer.is_valid(), serializer.errors)
        self.assertEqual(serializer.validated_data, {"name": "Renamed"})


@override_settings(SELF_MANAGED_LOCAL_FEATURES=True, EE_AVAILABLE=False, CLOUD_DEPLOYMENT=False)
class TestLocalHoldoutWrites(TestCase):
    @classmethod
    def setUpTestData(cls):
        super().setUpTestData()
        cls.organization, cls.team, cls.owner = User.objects.bootstrap(
            "Holdout test", email=f"owner-{uuid4()}@example.com", password=None
        )
        cls.member = User.objects.create_and_join(
            organization=cls.organization, email=f"member-{uuid4()}@example.com", password=None
        )
        with team_scope(cls.team.id):
            cls.holdout = ExperimentHoldout.objects.create(
                team=cls.team,
                created_by=cls.member,
                name="Control",
                filters=[{"rollout_percentage": 5, "properties": []}],
            )
            cls.flags = []
            for i in range(2):
                flag = FeatureFlag.objects.create(
                    team=cls.team,
                    created_by=cls.member,
                    key=f"test-control-{i}",
                    active=True,
                    filters={
                        "groups": [{"rollout_percentage": 100, "properties": []}],
                        "holdout": {"id": cls.holdout.id, "exclusion_percentage": 5},
                    },
                )
                Experiment.objects.create(
                    team=cls.team, created_by=cls.member, name=f"Experiment {i}", feature_flag=flag, holdout=cls.holdout
                )
                cls.flags.append(flag)

    def setUp(self) -> None:
        super().setUp()
        self.enterContext(team_scope(self.team.id))

    def _require_approval(self):
        ApprovalPolicy.objects.create(
            team=self.team,
            organization=self.organization,
            action_key="feature_flag.update",
            approver_config={"quorum": 1, "users": [self.owner.id]},
            allow_self_approve=False,
            created_by=self.owner,
        )

    def _update(self):
        serializer = ExperimentHoldoutSerializer(
            self.holdout,
            partial=True,
            data={"filters": [{"rollout_percentage": 17}], "name": "Updated"},
            context={"request": ServiceRequest(self.member, method="PATCH"), "get_team": lambda: self.team},
        )
        serializer.is_valid(raise_exception=True)
        serializer.save()

    def _request(self):
        self._require_approval()
        with self.assertRaises(ApprovalRequired) as caught:
            self._update()
        return caught.exception

    def _verify(self, percentage):
        for flag in self.flags:
            flag.refresh_from_db()
            self.assertEqual(flag.get_filters()["groups"][0]["rollout_percentage"], 100)
            expected = {"id": self.holdout.pk, "exclusion_percentage": percentage} if percentage is not None else None
            self.assertEqual(flag.get_filters().get("holdout"), expected)
            self.assertEqual(
                Experiment.objects.get(team=self.team, feature_flag=flag).holdout_id,
                self.holdout.pk if percentage is not None else None,
            )

    def test_no_policy_applies_to_both_flags_and_deletion_detaches_them(self):
        self._update()
        self._verify(17)
        revision = get_holdout_revision(team_id=self.team.id, holdout_id=self.holdout.pk)
        assert revision is not None
        change_holdout(team=self.team, user=self.member, expected=revision, edit=None)
        self._verify(None)
        self.assertFalse(ExperimentHoldout.objects.filter(team=self.team, id=revision.id).exists())

    def test_one_approval_covers_both_flags_and_preserves_the_rename(self):
        pending = self._request()
        response = ExperimentHoldoutViewSet().handle_exception(pending)
        self.assertEqual(response.status_code, 409)
        self.assertEqual(response.data["change_request_id"], str(pending.change_request.id))
        self._verify(5)
        result = ChangeRequestService(pending.change_request, self.owner).approve("Reviewed")
        self.assertEqual(result.status, "applied")
        self._verify(17)
        self.holdout.refresh_from_db()
        self.assertEqual(self.holdout.name, "Updated")
        self.assertEqual(ChangeRequest.objects.filter(team=self.team).count(), 1)

    def test_rejects_approval_if_an_experiment_changed_flags(self):
        change = self._request().change_request
        replacement = FeatureFlag.objects.create(team=self.team, key="replacement", created_by=self.member)
        Experiment.objects.filter(team=self.team, feature_flag=self.flags[1]).update(feature_flag=replacement)
        context = UpdateExperimentHoldoutAction.prepare_context(change, {"team": self.team})
        with self.assertRaises(PreconditionFailed):
            UpdateExperimentHoldoutAction.apply(change.intent, self.member, context)
        for flag in self.flags:
            flag.refresh_from_db()
            self.assertEqual(flag.get_filters()["holdout"]["exclusion_percentage"], 5)

    def test_rechecks_the_reviewed_revision_after_taking_the_lock(self):
        revision = get_holdout_revision(team_id=self.team.id, holdout_id=self.holdout.pk)
        assert revision is not None
        self.holdout.name = "Another name"
        self.holdout.save()
        with self.assertRaises(ValidationError):
            change_holdout(
                team=self.team,
                user=self.member,
                expected=revision,
                edit=HoldoutEdit(fields_set=frozenset({"filters"}), exclusion_percentage=22),
            )
        self._verify(5)
