import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "local-development-only-change-me")
WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False
ENABLE_PROXY_FIX = False

APP_NAME = "淘宝用户行为数仓 BI（商业智能）"
BABEL_DEFAULT_LOCALE = "zh"
LANGUAGES = {
    "zh": {"flag": "cn", "name": "简体中文"},
    "en": {"flag": "us", "name": "English"},
}
