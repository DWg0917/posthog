from posthog.api.routing import RouterRegistry
from posthog.settings import EE_AVAILABLE, SELF_MANAGED_LOCAL_FEATURES

if EE_AVAILABLE:
    from products.posthog_ai.backend.api import MCPToolsViewSet, TurnSuggestionsViewSet
from products.posthog_ai.backend.presentation.terminal_ai import TerminalAIViewSet


def register_routes(routers: RouterRegistry) -> None:
    if not (EE_AVAILABLE or SELF_MANAGED_LOCAL_FEATURES):
        return
    routers.projects.register(r"terminal_ai", TerminalAIViewSet, "project_terminal_ai", ["team_id"])
    if not EE_AVAILABLE:
        from products.posthog_ai.backend.presentation.local_chat import LocalConversationViewSet, LocalCoreMemoryViewSet

        routers.projects.register(
            r"conversations", LocalConversationViewSet, "project_local_conversations", ["team_id"]
        )
        routers.projects.register(r"core_memory", LocalCoreMemoryViewSet, "project_local_core_memory", ["team_id"])
        return
    routers.projects.register(
        r"mcp_tools",
        MCPToolsViewSet,
        "project_mcp_tools",
        ["team_id"],
    )
    routers.projects.register(
        r"turn_suggestions",
        TurnSuggestionsViewSet,
        "project_turn_suggestions",
        ["team_id"],
    )
