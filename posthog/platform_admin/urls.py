from django.urls import path

from . import views

app_name = "platform_admin"
urlpatterns = [
    path("", views.index, name="overview"),
    path("organizations/<uuid:organization_id>/", views.details, name="organization"),
    path("actions/<slug:operation>/", views.change, name="new"),
    path("actions/<slug:operation>/<uuid:target>/", views.change, name="change"),
    path("usage/<uuid:organization_id>/<slug:operation>/", views.statement, name="statement"),
    path("<slug:section>/", views.index, name="section"),
]
