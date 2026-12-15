"""Validation and CSV formatting helpers for the Taobao DW Web Importer."""

import csv
import io
import re
from datetime import datetime, timedelta, timezone

SUPPORTED_BEHAVIORS = ("pv", "cart", "fav", "buy")
SHANGHAI_TZ = timezone(timedelta(hours=8))
SAFE_NAME_RE = re.compile(r"[^a-zA-Z0-9._-]+")


def sanitize_filename(filename: str) -> str:
    """Produce a safe single-segment .csv filename."""
    base = (filename or "upload.csv").replace("\\", "/").split("/")[-1].strip()
    cleaned = SAFE_NAME_RE.sub("_", base).strip("._")
    if not cleaned:
        cleaned = "upload"
    if not cleaned.lower().endswith(".csv"):
        cleaned += ".csv"
    return cleaned[:80]


def parse_event_timestamp(value) -> int:
    """Accept a Unix integer timestamp or ISO-like datetime string (Asia/Shanghai)."""
    if value is None or str(value).strip() == "":
        raise ValueError("行为时间不能为空")
    raw = str(value).strip()
    if re.fullmatch(r"\d{9,11}", raw):
        ts = int(raw)
        if ts <= 0:
            raise ValueError("时间戳必须为正整数")
        return ts
    normalized = raw.replace("T", " ")
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            dt = datetime.strptime(normalized, fmt).replace(tzinfo=SHANGHAI_TZ)
            return int(dt.timestamp())
        except ValueError:
            continue
    raise ValueError(f"无法解析时间格式: {raw}")


def validate_csv_content(csv_text: str, max_errors: int = 10) -> dict:
    """Validate headerless 5-column UserBehavior CSV content and normalize lines."""
    if not csv_text or not csv_text.strip():
        raise ValueError("CSV 内容为空，请上传有效数据文件")

    reader = csv.reader(io.StringIO(csv_text.lstrip("\ufeff")))
    valid_lines = []
    errors = []
    counts = {b: 0 for b in SUPPORTED_BEHAVIORS}
    min_ts = None
    max_ts = None

    for line_no, row in enumerate(reader, start=1):
        if not row or all(not cell.strip() for cell in row):
            continue
        # Allow skipping an optional header row if the first row has literal column names
        if line_no == 1 and row[0].strip().lower() in ("user_id", "userid", "用户id", "用户编号"):
            continue
        if len(row) != 5:
            errors.append(f"第 {line_no} 行列数不是 5 列（实际 {len(row)} 列）")
            if len(errors) >= max_errors:
                break
            continue

        user_id, item_id, category_id, behavior, ts_raw = [c.strip() for c in row]
        if not user_id or not item_id or not category_id:
            errors.append(f"第 {line_no} 行存在空主键（用户/商品/品类 ID 不能为空）")
        elif not (user_id.isdigit() and item_id.isdigit() and category_id.isdigit()):
            errors.append(f"第 {line_no} 行主键必须为数字 ID")
        elif behavior not in SUPPORTED_BEHAVIORS:
            errors.append(f"第 {line_no} 行行为类型非法: {behavior}（仅支持 pv/cart/fav/buy）")
        else:
            try:
                ts = parse_event_timestamp(ts_raw)
                counts[behavior] += 1
                min_ts = ts if min_ts is None else min(min_ts, ts)
                max_ts = ts if max_ts is None else max(max_ts, ts)
                valid_lines.append(f"{user_id},{item_id},{category_id},{behavior},{ts}")
            except ValueError as exc:
                errors.append(f"第 {line_no} 行时间错误: {exc}")

        if len(errors) >= max_errors:
            break

    if errors:
        raise ValueError("；".join(errors))
    if not valid_lines:
        raise ValueError("未检测到有效数据行")

    return {
        "rows": len(valid_lines),
        "counts": counts,
        "min_dt": datetime.fromtimestamp(min_ts, SHANGHAI_TZ).strftime("%Y-%m-%d %H:%M:%S"),
        "max_dt": datetime.fromtimestamp(max_ts, SHANGHAI_TZ).strftime("%Y-%m-%d %H:%M:%S"),
        "normalized_csv": "\n".join(valid_lines) + "\n",
    }


def build_csv_from_records(records: list) -> dict:
    """Validate and serialize manual JSON behavior records into standard 5-column CSV."""
    if not isinstance(records, list) or not records:
        raise ValueError("请至少添加 1 条行为记录")
    lines = []
    for idx, rec in enumerate(records, start=1):
        if not isinstance(rec, dict):
            raise ValueError(f"第 {idx} 条记录格式无效")
        user_id = str(rec.get("user_id", "")).strip()
        item_id = str(rec.get("item_id", "")).strip()
        category_id = str(rec.get("category_id", "")).strip()
        behavior = str(rec.get("behavior_type", "")).strip().lower()
        ts_val = rec.get("event_time") or rec.get("ts")
        ts = parse_event_timestamp(ts_val)
        lines.append(f"{user_id},{item_id},{category_id},{behavior},{ts}")
    return validate_csv_content("\n".join(lines))
