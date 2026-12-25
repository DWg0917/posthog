from posthog.api.routing import RouterRegistry
from posthog.settings import EE_AVAILABLE, SELF_MANAGED_LOCAL_FEATURES

from products.groups.backend.presentation.views import GroupsTypesViewSet, GroupsViewSet


def register_routes(routers: RouterRegistry) -> None:
    if not (EE_AVAILABLE or SELF_MANAGED_LOCAL_FEATURES):
        return

    routers.projects.register(r"groups", GroupsViewSet, "project_groups", ["team_id"])
    routers.projects.register(r"groups_types", GroupsTypesViewSet, "project_groups_types", ["project_id"])
