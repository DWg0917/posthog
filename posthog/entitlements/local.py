from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from posthog.models.organization import ProductFeature


LOCAL_FEATURES = (
    "organizations_projects",
    "access_control",
    "role_based_access",
    "property_access_control",
    "approvals",
    "organization_invite_settings",
    "organization_security_settings",
    "ip_restrictions",
    "member_governance",
    "audit_logs",
    "white_labelling",
    "2fa_enforcement",
    "social_sso",
    "automatic_provisioning",
    "sso_enforcement",
    "saml",
    "oidc",
    "scim",
    "personal_api_keys",
    "paths_advanced",
    "correlation_analysis",
    "group_analytics",
    "behavioral_cohort_filtering",
    "ingestion_taxonomy",
    "subscriptions",
    "alerts",
    "high_frequency_alerts",
    "real_time_alerts",
    "data_color_themes",
    "data_pipelines",
    "recordings_playlists",
    "recordings_file_export",
    "recordings_performance",
    "session_replay_sampling",
    "replay_recording_duration_minimum",
    "replay_feature_flag_based_recording",
    "session_replay_data_retention",
    "logs_retention_30d",
    "surveys_styling",
    "surveys_recurring",
    "surveys_multiple_questions",
    "toolbar_heatmaps",
)


def local_product_features(
    *, enabled: bool, cloud: bool, enterprise: bool, xaa: bool = False
) -> list["ProductFeature"] | None:
    if not enabled or cloud or enterprise:
        return None
    features = LOCAL_FEATURES + (("xaa_authentication",) if xaa else ())
    return [
        {
            "key": key,
            "name": key.replace("_", " ").capitalize(),
            "description": "",
            "unit": "months" if key == "session_replay_data_retention" else None,
            "limit": 60 if key == "session_replay_data_retention" else None,
            "note": None,
            "is_plan_default": True,
        }
        for key in features
    ]
