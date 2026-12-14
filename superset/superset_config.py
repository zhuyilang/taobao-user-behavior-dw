import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "local-development-only-change-me")
WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False
ENABLE_PROXY_FIX = False
