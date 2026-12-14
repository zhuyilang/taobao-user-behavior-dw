"""Pure-Python conformed dimension definitions and modeling constants."""

SUPPORTED_BEHAVIORS = ("pv", "cart", "fav", "buy")

DEFAULT_MIN_DATE = "2017-11-25"
DEFAULT_MAX_DATE = "2017-12-03"

BEHAVIOR_DIM_ROWS = [
    (1, "pv", "浏览", 1),
    (2, "cart", "加购", 2),
    (3, "fav", "收藏", 3),
    (4, "buy", "购买", 4),
]

DAY_OF_WEEK_NAMES = {
    1: "周日",
    2: "周一",
    3: "周二",
    4: "周三",
    5: "周四",
    6: "周五",
    7: "周六",
}


def classify_time_period(hour: int) -> str:
    """Classify 0-23 hour into Chinese business time periods."""
    if 0 <= hour <= 5:
        return "凌晨"
    if 6 <= hour <= 11:
        return "上午"
    if 12 <= hour <= 13:
        return "中午"
    if 14 <= hour <= 17:
        return "下午"
    if 18 <= hour <= 23:
        return "晚上"
    raise ValueError(f"Hour out of range [0, 23]: {hour}")


def build_hour_dim_rows():
    """Return 24 conformed rows for dim_time_hour."""
    return [
        (hour, f"{hour:02d}", classify_time_period(hour))
        for hour in range(24)
    ]
