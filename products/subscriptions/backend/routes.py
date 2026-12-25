from posthog.api.routing import RouterRegistry
from posthog.settings import EE_AVAILABLE, SELF_MANAGED_LOCAL_FEATURES

if EE_AVAILABLE or SELF_MANAGED_LOCAL_FEATURES:
    from products.subscriptions.backend.presentation.views import SubscriptionDeliveryViewSet, SubscriptionViewSet


def register_routes(routers: RouterRegistry) -> None:
    if not (EE_AVAILABLE or SELF_MANAGED_LOCAL_FEATURES):
        return

    subscriptions_router = routers.projects.register(
        r"subscriptions", SubscriptionViewSet, "project_subscriptions", ["team_id"]
    )
    subscriptions_router.register(
        r"deliveries",
        SubscriptionDeliveryViewSet,
        "project_subscription_deliveries",
        ["team_id", "subscription_id"],
    )
