from django.urls import path
from .views import planner
app_name='obn_optimizer'
urlpatterns=[path('',planner,name='planner')]
