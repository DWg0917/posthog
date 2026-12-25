from posthog.api.routing import RouterRegistry
from posthog.settings import EE_AVAILABLE, SELF_MANAGED_LOCAL_FEATURES

from products.experiments.backend.presentation.web_experiments import WebExperimentViewSet, web_experiments

# posthog-js calls `web_experiments` at `api/web_experiments`, which is outside the `api/experiments/`
# mount that `api_urlpatterns` gets. So `posthog/urls.py` keeps that path. It imports the view from here
# because core loads `backend.routes` by name, while `backend.presentation.web_experiments` is internal.
__all__ = ["register_routes", "web_experiments"]


def register_routes(routers: RouterRegistry) -> None:
    # The web experiments API does not need EE, so it registers before the EE gate.
    routers.projects.register(r"web_experiments", WebExperimentViewSet, "web_experiments", ["project_id"])

    if not (EE_AVAILABLE or SELF_MANAGED_LOCAL_FEATURES):
        return

    if EE_AVAILABLE:
        from ee.clickhouse.views.experiment_holdouts import ExperimentHoldoutViewSet
    else:
        from products.experiments.backend.presentation.local_holdouts import ExperimentHoldoutViewSet

    from products.experiments.backend.presentation.saved_metrics import ExperimentSavedMetricViewSet
    from products.experiments.backend.presentation.views import EnterpriseExperimentsViewSet

    routers.projects.register(r"experiments", EnterpriseExperimentsViewSet, "project_experiments", ["project_id"])
    routers.projects.register(
        r"experiment_holdouts", ExperimentHoldoutViewSet, "project_experiment_holdouts", ["project_id"]
    )
    routers.projects.register(
        r"experiment_saved_metrics", ExperimentSavedMetricViewSet, "project_experiment_saved_metrics", ["project_id"]
    )
