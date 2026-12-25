from posthog.settings import EE_AVAILABLE

if EE_AVAILABLE:
    from .mcp_tools import MCPToolsViewSet
    from .turn_suggestions import TurnSuggestionsViewSet

    __all__ = ["MCPToolsViewSet", "TurnSuggestionsViewSet"]
else:
    __all__ = []
