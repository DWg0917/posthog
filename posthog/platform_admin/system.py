from django.conf import settings

from posthog import health

from .runtime import ai_routes


def services() -> dict[str, object]:
    checks = [
        ("PostgreSQL", health.is_postgres_connected),
        ("Redis", health.is_cache_backend_connected),
        ("ClickHouse", health.is_clickhouse_connected),
        ("Kafka", health.is_kafka_connected),
        ("Celery", health.is_celery_broker_connected),
    ]
    return {
        "checks": [(name, probe()) for name, probe in checks],
        "email": bool(settings.EMAIL_ENABLED and settings.EMAIL_HOST),
        "storage": bool(getattr(settings, "OBJECT_STORAGE_ENABLED", False)),
        "gateway": bool(settings.AI_GATEWAY_URL and settings.AI_GATEWAY_API_KEY and settings.SELF_MANAGED_AI_MODEL),
        "models": list(ai_routes().values()),
    }
