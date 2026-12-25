from collections.abc import AsyncGenerator
from typing import cast
from uuid import UUID, uuid4

from django.conf import settings
from django.db.models import QuerySet
from django.http import HttpResponse, StreamingHttpResponse
from django.utils import timezone

from drf_spectacular.types import OpenApiTypes
from drf_spectacular.utils import extend_schema
from loginas.utils import is_impersonated_session
from rest_framework import mixins, serializers, viewsets
from rest_framework.decorators import action
from rest_framework.exceptions import APIException, PermissionDenied
from rest_framework.permissions import BasePermission
from rest_framework.request import Request
from rest_framework.response import Response

from posthog.api.pagination import BoundedLimitOffsetPagination
from posthog.api.routing import TeamAndOrgViewSetMixin
from posthog.api.shared import UserBasicSerializer
from posthog.api.streaming import sse_streaming_response
from posthog.auth import SessionAuthentication
from posthog.llm.gateway_client import resolve_ai_gateway_config
from posthog.models.user import User
from posthog.permissions import TeamMemberStrictManagementPermission
from posthog.platform_admin.runtime import can_use_ai
from posthog.rate_limit import AIBurstRateThrottle
from posthog.renderers import SafeJSONRenderer, ServerSentEventRenderer
from posthog.sync_stream import iter_async_stream

from products.posthog_ai.backend.models import Conversation, CoreMemory
from products.posthog_ai.backend.models.assistant import CORE_MEMORY_MAX_CHARACTERS
from products.posthog_ai.backend.services.local_analytics import InvalidEventRequest, is_event_request, parse_request
from products.posthog_ai.backend.services.local_chat import (
    INTERRUPTED,
    begin_turn,
    cancel_turn,
    chat_events,
    finish_turn,
    visible_chats,
)


class ChatUnavailable(APIException):
    status_code = 400
    default_code = "model_not_configured"
    default_detail = "未配置模型，暂时无法对话或分析。可以用 /事件 7天 查看趋势，或用 /对比 7天 比较最近两周。"


def _requires_model(content: str) -> bool:
    if not is_event_request(content):
        return True
    try:
        return parse_request(content).question is not None
    except InvalidEventRequest:
        # The local handler returns usage help for malformed commands without sending them to a provider.
        return False


class PersonalChatAccess(BasePermission):
    def has_permission(self, request: Request, view: viewsets.GenericViewSet) -> bool:
        return (
            settings.SELF_MANAGED_LOCAL_FEATURES
            and not settings.EE_AVAILABLE
            and isinstance(request.successful_authenticator, SessionAuthentication)
            and not is_impersonated_session(request)
        )


class ChatPagination(BoundedLimitOffsetPagination):
    default_limit = 50
    max_limit = 100


class MemoryAlreadyExists(APIException):
    status_code = 409
    default_detail = "Someone already saved project memory. Reload the page before editing it."


class LocalCoreMemorySerializer(serializers.ModelSerializer):
    text = serializers.CharField(max_length=CORE_MEMORY_MAX_CHARACTERS, allow_blank=True, trim_whitespace=False)

    class Meta:
        model = CoreMemory
        fields = ["id", "text"]
        read_only_fields = ["id"]

    def create(self, validated_data: dict) -> CoreMemory:
        memory, created = CoreMemory.objects.get_or_create(
            team_id=validated_data["team_id"],
            defaults={"text": validated_data["text"], "scraping_status": CoreMemory.ScrapingStatus.SKIPPED},
        )
        if not created:
            raise MemoryAlreadyExists()
        return memory


class LocalCoreMemoryViewSet(
    TeamAndOrgViewSetMixin,
    viewsets.GenericViewSet,
    mixins.ListModelMixin,
    mixins.RetrieveModelMixin,
    mixins.CreateModelMixin,
    mixins.UpdateModelMixin,
):
    scope_object = "INTERNAL"
    authentication_classes = [SessionAuthentication]
    permission_classes = [PersonalChatAccess, TeamMemberStrictManagementPermission]
    pagination_class = ChatPagination
    serializer_class = LocalCoreMemorySerializer
    queryset = CoreMemory.objects.order_by("id")
    path_parameters = {"pk": UUID}

    def perform_create(self, serializer: LocalCoreMemorySerializer) -> None:
        serializer.save(team_id=self.team_id)


class LocalConversationSerializer(serializers.ModelSerializer):
    user = UserBasicSerializer(read_only=True)

    class Meta:
        model = Conversation
        fields = ["id", "user", "type", "status", "title", "topic", "created_at", "updated_at"]
        read_only_fields = fields


class LocalMessageSerializer(serializers.Serializer):
    id = serializers.CharField(read_only=True)
    content = serializers.CharField(read_only=True)
    type = serializers.CharField(read_only=True)
    trace_id = serializers.CharField(read_only=True, required=False)


class LocalConversationDetailSerializer(LocalConversationSerializer):
    messages = LocalMessageSerializer(source="messages_json", many=True, read_only=True)

    class Meta(LocalConversationSerializer.Meta):
        fields = [*LocalConversationSerializer.Meta.fields, "messages"]
        read_only_fields = fields


class ChatRequestSerializer(serializers.Serializer):
    content = serializers.CharField(
        max_length=24000,
        trim_whitespace=False,
        allow_null=True,
        help_text="Your message. Use null to reconnect without submitting another message.",
    )
    conversation = serializers.UUIDField(
        required=False, allow_null=True, help_text="The conversation ID generated by the chat client."
    )
    trace_id = serializers.UUIDField(required=False, default=uuid4, help_text="Use the same ID when retrying a turn.")

    def validate(self, attrs: dict) -> dict:
        if self.initial_data.get("resume_payload") is not None:
            raise serializers.ValidationError("This chat cannot approve external actions.")
        if attrs["content"] is None and not attrs.get("conversation"):
            raise serializers.ValidationError("Choose a conversation to reconnect.")
        if attrs["content"] is not None and not attrs["content"].strip():
            raise serializers.ValidationError("Enter a message.")
        return attrs


class RenameChatSerializer(serializers.Serializer):
    title = serializers.CharField(
        max_length=Conversation.TITLE_MAX_LENGTH, help_text="The title shown in your chat history."
    )


class LocalConversationViewSet(
    TeamAndOrgViewSetMixin,
    viewsets.GenericViewSet,
    mixins.ListModelMixin,
    mixins.RetrieveModelMixin,
    mixins.DestroyModelMixin,
):
    scope_object = "conversation"
    permission_classes = [PersonalChatAccess]
    authentication_classes = [SessionAuthentication]
    renderer_classes = [SafeJSONRenderer, ServerSentEventRenderer]
    pagination_class = ChatPagination
    queryset = Conversation.objects.all()
    serializer_class = LocalConversationSerializer
    path_parameters = {"pk": UUID}

    def get_serializer_class(self) -> type[serializers.BaseSerializer]:
        if self.action == "retrieve":
            return LocalConversationDetailSerializer
        return super().get_serializer_class()

    def safely_get_queryset(self, queryset: QuerySet) -> QuerySet:
        chats = (
            visible_chats(team_id=self.team_id, user_id=cast(User, self.request.user).pk)
            .select_related("user")
            .order_by("-updated_at", "-id")
        )
        return chats.defer("messages_json") if self.action == "list" else chats

    def perform_destroy(self, instance: Conversation) -> None:
        instance.deleted = True
        instance.deleted_at = timezone.now()
        instance.status = Conversation.Status.IDLE
        instance.save(update_fields=["deleted", "deleted_at", "status", "updated_at"])

    @extend_schema(request=RenameChatSerializer, responses=LocalConversationSerializer)
    def partial_update(self, request: Request, **kwargs: object) -> Response:
        chat = self.get_object()
        rename = RenameChatSerializer(data=request.data)
        rename.is_valid(raise_exception=True)
        chat.title = rename.validated_data["title"]
        chat.save(update_fields=["title", "updated_at"])
        return Response(LocalConversationSerializer(chat).data)

    @extend_schema(request=None, responses={204: None})
    @action(detail=True, methods=["patch", "put"])
    def cancel(self, request: Request, **kwargs: object) -> Response:
        chat = self.get_object()
        cancel_turn(team_id=self.team_id, user_id=chat.user_id, conversation_id=chat.id)
        return Response(status=204)

    @extend_schema(
        request=ChatRequestSerializer,
        responses={(200, "text/event-stream"): OpenApiTypes.STR},
        description="Send a message to your configured model or reconnect to a private chat.",
    )
    def create(self, request: Request, **kwargs: object) -> HttpResponse | StreamingHttpResponse:
        payload = ChatRequestSerializer(data=request.data)
        payload.is_valid(raise_exception=True)
        fields = payload.validated_data
        if fields["content"] is not None:
            if self.team.organization.is_ai_data_processing_approved is not True:
                raise PermissionDenied("Enable AI data processing in organization settings to send messages.")
            if not can_use_ai(self.team.organization):
                raise PermissionDenied("AI is disabled for this organization. Contact your platform administrator.")
            if _requires_model(fields["content"]) and (
                not settings.SELF_MANAGED_AI_MODEL or resolve_ai_gateway_config() is None
            ):
                raise ChatUnavailable()
        user = cast(User, request.user)

        def check_message_limit() -> None:
            throttle = AIBurstRateThrottle()
            if not throttle.allow_request(request, self):
                self.throttled(request, throttle.wait())

        chat, turn = begin_turn(
            team_id=self.team_id,
            user_id=user.pk,
            conversation_id=fields.get("conversation") or uuid4(),
            trace_id=fields["trace_id"],
            content=fields["content"],
            check_message_limit=check_message_limit,
        )
        chat.user = user
        header = dict(LocalConversationSerializer(chat).data)

        def stream() -> AsyncGenerator[bytes]:
            return chat_events(chat, header, turn)

        response = sse_streaming_response(
            stream() if settings.SERVER_GATEWAY_INTERFACE == "ASGI" else iter_async_stream(stream),
            endpoint="self_managed_chat",
        )
        if response.status_code != 200 and turn is not None:
            finish_turn(turn, {"id": str(uuid4()), "type": "ai/failure", "content": INTERRUPTED})
        return response
