from django.db import transaction

from rest_framework.exceptions import PermissionDenied, ValidationError

from posthog.models.team import Team
from posthog.models.user import User

from products.access_control.backend.facade.user_access_control import UserAccessControl
from products.experiments.backend.facade.contracts import HoldoutEdit, HoldoutRevision
from products.experiments.backend.models.experiment import Experiment, ExperimentHoldout
from products.feature_flags.backend.facade.api import update_flag, user_can_edit_flag
from products.feature_flags.backend.facade.filters import set_holdout


def _revision(holdout: ExperimentHoldout, links: tuple[tuple[int, int], ...]) -> HoldoutRevision:
    return HoldoutRevision(
        id=holdout.id,
        created_by_id=holdout.created_by_id,
        updated_at=holdout.updated_at,
        exclusion_percentage=holdout.exclusion_percentage,
        linked_flags=links,
    )


def current_revision(*, team_id: int, holdout_id: int) -> HoldoutRevision | None:
    holdout = ExperimentHoldout.objects.filter(team_id=team_id, id=holdout_id).first()
    if holdout is None:
        return None
    links = Experiment.objects.filter(team_id=team_id, holdout_id=holdout_id).order_by("id")
    return _revision(holdout, tuple(links.values_list("id", "feature_flag_id")))


@transaction.atomic
def apply_change(
    *, team: Team, user: User, expected: HoldoutRevision, edit: HoldoutEdit | None, approved: bool
) -> HoldoutRevision | None:
    holdout = ExperimentHoldout.objects.select_for_update().filter(team_id=team.id, id=expected.id).first()
    if holdout is None:
        raise ValidationError("This holdout no longer exists.")
    if not isinstance(user, User):
        raise PermissionDenied("Sign in to change this holdout.")
    access = UserAccessControl(user=user, team=team)
    if not access.check_access_level_for_resource(
        "experiment_holdout", "editor"
    ) or not access.check_access_level_for_object(holdout, "editor"):
        raise PermissionDenied("You need editor access to this holdout.")
    experiments = list(
        Experiment.objects.select_for_update()
        .filter(team_id=team.id, holdout_id=holdout.id)
        .select_related("feature_flag")
        .order_by("feature_flag_id", "id")
    )
    links = tuple(sorted((experiment.id, experiment.feature_flag_id) for experiment in experiments))
    if _revision(holdout, links) != expected:
        raise ValidationError("This holdout or its linked experiments changed. Review them again.")
    percentage = edit.exclusion_percentage if edit else None
    if edit and "filters" in edit.fields_set:
        if isinstance(percentage, bool) or not isinstance(percentage, (int, float)) or not 0 <= percentage <= 100:
            raise ValidationError("Enter a percentage between 0 and 100.")
        holdout.filters = [{"rollout_percentage": percentage, "properties": []}]
    if edit is None or ("filters" in edit.fields_set and percentage != expected.exclusion_percentage):
        flags = {experiment.feature_flag_id: experiment.feature_flag for experiment in experiments}
        for experiment in experiments:
            flag = experiment.feature_flag
            if (
                flag.team_id != team.id
                or not access.check_access_level_for_resource("experiment", "editor")
                or not access.check_access_level_for_object(experiment, "editor")
                or not access.check_access_level_for_resource("feature_flag", "editor")
                or not user_can_edit_flag(flag, team=team, user=user)
            ):
                raise PermissionDenied("You need editor access to every linked experiment and feature flag.")
            if experiment.is_rule_linked:
                raise ValidationError("Remove rule-linked experiments from this holdout first.")
            attached = flag.get_filters().get("holdout")
            if attached and attached.get("id") != holdout.id:
                raise ValidationError("A linked feature flag now belongs to a different holdout.")
        for flag in flags.values():
            filters = set_holdout(
                flag.get_filters(), holdout_id=holdout.id if edit else None, exclusion_percentage=percentage
            )
            update_flag(
                flag, {"filters": filters}, team=team, user=user, serializer_context={"approval_apply": approved}
            )
    if edit is None:
        holdout.delete()
        return None
    if "name" in edit.fields_set:
        holdout.name = edit.name
    if "description" in edit.fields_set:
        holdout.description = edit.description
    holdout.save()
    return _revision(holdout, links)
