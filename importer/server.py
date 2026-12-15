"""Lightweight Web Data Importer & Offline ETL Batch Manager for taobao-dw."""

import json
import os
import subprocess
import threading
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse, urlunparse

from validator import build_csv_from_records, sanitize_filename, validate_csv_content


PORT = int(os.getenv("IMPORTER_PORT", "8090"))
NAMENODE_WEBHDFS = os.getenv("NAMENODE_WEBHDFS", "http://namenode:9870/webhdfs/v1")
HDFS_RAW_DIR = "/data/raw"
HDFS_DEFAULT_FS = os.getenv("HDFS_DEFAULT_FS", "hdfs://namenode:9000")
SPARK_SUBMIT = "/opt/bitnami/spark/bin/spark-submit"
MYSQL_JAR = "/opt/spark-jars/mysql-connector-j-8.0.33.jar"
PROTECTED_FILES = {"UserBehavior_10m.csv", "UserBehavior.csv"}
SHANGHAI_TZ = timezone(timedelta(hours=8))
HTML_PATH = Path(__file__).parent / "index.html"

JOB_LOCK = threading.Lock()
JOB_STATE = {
    "status": "idle",  # idle | running | succeeded | failed
    "step_index": 0,
    "total_steps": 5,
    "step_name": "待命（空闲）",
    "input_path": f"{HDFS_DEFAULT_FS}{HDFS_RAW_DIR}",
    "disable_date_filter": False,
    "started_at": None,
    "finished_at": None,
    "error": None,
    "logs": [],
}


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _now_str() -> str:
    return datetime.now(SHANGHAI_TZ).strftime("%Y-%m-%d %H:%M:%S")


def _append_log(msg: str) -> None:
    line = f"[{_now_str()}] {msg}"
    with JOB_LOCK:
        JOB_STATE["logs"].append(line)
        if len(JOB_STATE["logs"]) > 150:
            JOB_STATE["logs"] = JOB_STATE["logs"][-150:]


def hdfs_list_raw_files() -> list:
    url = f"{NAMENODE_WEBHDFS}{HDFS_RAW_DIR}?op=LISTSTATUS&user.name=root"
    try:
        with urllib.request.urlopen(url, timeout=10) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        return [{"error": f"无法连接 HDFS: {exc}"}]

    files = []
    for item in payload.get("FileStatuses", {}).get("FileStatus", []):
        if item.get("type") != "FILE":
            continue
        name = item.get("pathSuffix", "")
        size_bytes = int(item.get("length", 0))
        mtime_ms = int(item.get("modificationTime", 0))
        mtime_str = (
            datetime.fromtimestamp(mtime_ms / 1000, SHANGHAI_TZ).strftime("%Y-%m-%d %H:%M:%S")
            if mtime_ms
            else ""
        )
        files.append(
            {
                "name": name,
                "hdfs_path": f"{HDFS_RAW_DIR}/{name}",
                "size_bytes": size_bytes,
                "size_human": _format_size(size_bytes),
                "modified_at": mtime_str,
                "protected": name in PROTECTED_FILES,
            }
        )
    files.sort(key=lambda x: (not x["protected"], x["name"]))
    return files


def _format_size(num_bytes: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if num_bytes < 1024 or unit == "GB":
            return f"{num_bytes:.1f} {unit}" if unit != "B" else f"{num_bytes} B"
        num_bytes /= 1024.0
    return f"{num_bytes:.1f} GB"


def hdfs_upload_bytes(filename: str, data: bytes) -> str:
    safe = sanitize_filename(filename)
    hdfs_path = f"{HDFS_RAW_DIR}/{safe}"
    create_url = (
        f"{NAMENODE_WEBHDFS}{urllib.parse.quote(hdfs_path)}"
        f"?op=CREATE&overwrite=true&user.name=root"
    )
    opener = urllib.request.build_opener(_NoRedirect)
    location = None
    try:
        opener.open(urllib.request.Request(create_url, method="PUT"), timeout=15)
    except urllib.error.HTTPError as exc:
        if exc.code in (307, 302, 301):
            location = exc.headers.get("Location")
        else:
            raise RuntimeError(f"HDFS 创建文件失败 ({exc.code}): {exc.read().decode('utf-8', 'ignore')}") from exc

    if not location:
        raise RuntimeError("HDFS WebHDFS 未返回 DataNode 上传地址")

    try:
        req = urllib.request.Request(
            location,
            data=data,
            method="PUT",
            headers={"Content-Type": "application/octet-stream"},
        )
        with urllib.request.urlopen(req, timeout=60) as resp:
            if resp.status not in (200, 201):
                raise RuntimeError(f"HDFS 写入失败，状态码 {resp.status}")
    except urllib.error.URLError:
        # Fallback: rewrite container hostname to docker service alias `datanode`
        parsed = urlparse(location)
        fallback = urlunparse(parsed._replace(netloc=f"datanode:{parsed.port or 9864}"))
        req2 = urllib.request.Request(
            fallback,
            data=data,
            method="PUT",
            headers={"Content-Type": "application/octet-stream"},
        )
        with urllib.request.urlopen(req2, timeout=60) as resp:
            if resp.status not in (200, 201):
                raise RuntimeError(f"HDFS 写入失败，状态码 {resp.status}")

    return hdfs_path


def hdfs_delete_file(filename: str) -> bool:
    safe = sanitize_filename(filename)
    if safe in PROTECTED_FILES:
        raise ValueError(f"核心原始数据集 {safe} 受保护，禁止删除")
    hdfs_path = f"{HDFS_RAW_DIR}/{safe}"
    url = f"{NAMENODE_WEBHDFS}{urllib.parse.quote(hdfs_path)}?op=DELETE&user.name=root"
    req = urllib.request.Request(url, method="DELETE")
    with urllib.request.urlopen(req, timeout=15) as resp:
        result = json.loads(resp.read().decode("utf-8"))
        return bool(result.get("boolean"))


def start_batch_job(input_uri: str, disable_date_filter: bool = False) -> bool:
    with JOB_LOCK:
        if JOB_STATE["status"] == "running":
            return False
        JOB_STATE.update(
            {
                "status": "running",
                "step_index": 0,
                "total_steps": 5,
                "step_name": "准备启动 Spark 离线加工任务...",
                "input_path": input_uri,
                "disable_date_filter": disable_date_filter,
                "started_at": _now_str(),
                "finished_at": None,
                "error": None,
                "logs": [f"[{_now_str()}] 启动全链路离线批处理，数据源: {input_uri}"],
            }
        )

    thread = threading.Thread(
        target=_run_batch_worker,
        args=(input_uri, disable_date_filter),
        daemon=True,
    )
    thread.start()
    return True


def _run_batch_worker(input_uri: str, disable_date_filter: bool) -> None:
    dwd_args = ["/opt/spark-apps/dwd_build.py"]
    if disable_date_filter:
        dwd_args.append("--disable-date-filter")

    steps = [
        ("1/5 ODS 贴源层入仓（ods_load.py）", ["/opt/spark-apps/ods_load.py", "--input", input_uri]),
        ("2/5 DWD 清洗与星型模型构建（dwd_build.py）", dwd_args),
        ("3/5 DWS 7大主题汇总（dws_build.py）", ["/opt/spark-apps/dws_build.py"]),
        ("4/5 ADS 应用指标发布至 MySQL（ads_build.py）", ["/opt/spark-apps/ads_build.py"]),
        ("5/5 全链路 DQ 数据质量稽核（dq_check.py）", ["/opt/spark-apps/dq_check.py", "--input", input_uri]),
    ]

    common_args = [
        SPARK_SUBMIT,
        "--master",
        "local[4]",
        "--driver-memory",
        os.getenv("SPARK_DRIVER_MEMORY", "4g"),
        "--jars",
        MYSQL_JAR,
    ]

    try:
        for idx, (label, script_args) in enumerate(steps, start=1):
            with JOB_LOCK:
                JOB_STATE["step_index"] = idx
                JOB_STATE["step_name"] = label
            _append_log(f"开始执行 {label}")

            proc = subprocess.Popen(
                common_args + script_args,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            assert proc.stdout is not None
            for raw_line in proc.stdout:
                line = raw_line.strip()
                if not line:
                    continue
                if any(
                    kw in line
                    for kw in (
                        "ODS rows",
                        "DWD star schema",
                        "DWS daily",
                        "ADS dashboard",
                        " | PASS | ",
                        " | FAIL | ",
                        "ERROR",
                        "Exception",
                        "Traceback",
                    )
                ):
                    _append_log(line)
            ret = proc.wait()
            if ret != 0:
                raise RuntimeError(f"{label} 执行失败（退出码 {ret}）")
            _append_log(f"完成 {label}")

        with JOB_LOCK:
            JOB_STATE["status"] = "succeeded"
            JOB_STATE["step_name"] = "全部 5 步离线加工与质量稽核完成（请刷新 Superset 看板）"
            JOB_STATE["finished_at"] = _now_str()
        _append_log("全链路加工完成！MySQL ADS 层与 DQ 稽核表已同步更新。")
    except Exception as exc:
        with JOB_LOCK:
            JOB_STATE["status"] = "failed"
            JOB_STATE["step_name"] = f"执行失败：{exc}"
            JOB_STATE["error"] = str(exc)
            JOB_STATE["finished_at"] = _now_str()
        _append_log(f"任务异常中止: {exc}")


SAMPLE_CSV = (
    "9900001,812879,4756105,pv,1512306000\n"
    "9900001,812879,4756105,cart,1512306060\n"
    "9900001,812879,4756105,buy,1512306120\n"
    "9900002,3845720,3607361,pv,1512306200\n"
    "9900002,3845720,3607361,fav,1512306260\n"
    "9900003,138964,3607361,pv,1512306300\n"
    "9900003,138964,3607361,buy,1512306360\n"
)


class ImporterHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def _send_json(self, payload: dict, status: int = HTTPStatus.OK) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length", "0"))
        if length > 50 * 1024 * 1024:
            raise ValueError("单次请求体超过 50 MB 上限，超大文件请使用 HDFS 命令上传")
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/api/health":
            self._send_json({"ok": True})
            return
        if path == "/api/status":
            with JOB_LOCK:
                job_copy = dict(JOB_STATE)
                job_copy["logs"] = list(JOB_STATE["logs"])
            self._send_json({"files": hdfs_list_raw_files(), "job": job_copy})
            return
        if path == "/api/sample-csv":
            data = SAMPLE_CSV.encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/csv; charset=utf-8")
            self.send_header("Content-Disposition", 'attachment; filename="UserBehavior_sample.csv"')
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            return
        if path in ("/", "/index.html"):
            html = HTML_PATH.read_bytes()
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html)))
            self.end_headers()
            self.wfile.write(html)
            return
        self._send_json({"error": "Not Found"}, HTTPStatus.NOT_FOUND)

    def do_POST(self):
        path = urlparse(self.path).path
        try:
            body = self._read_json()
            if path == "/api/upload-csv":
                filename = body.get("filename") or "upload.csv"
                content = body.get("content", "")
                mode = body.get("mode", "append")  # append | replace
                run_now = bool(body.get("run_now", True))
                disable_date_filter = bool(body.get("disable_date_filter", False))

                summary = validate_csv_content(content)
                ts_tag = datetime.now(SHANGHAI_TZ).strftime("%Y%m%d_%H%M%S")
                safe_name = sanitize_filename(f"upload_{ts_tag}_{filename}")
                hdfs_path = hdfs_upload_bytes(safe_name, summary["normalized_csv"].encode("utf-8"))

                started = False
                if run_now:
                    target_uri = (
                        f"{HDFS_DEFAULT_FS}{HDFS_RAW_DIR}"
                        if mode == "append"
                        else f"{HDFS_DEFAULT_FS}{hdfs_path}"
                    )
                    started = start_batch_job(target_uri, disable_date_filter=disable_date_filter)

                self._send_json(
                    {
                        "ok": True,
                        "filename": safe_name,
                        "hdfs_path": hdfs_path,
                        "rows": summary["rows"],
                        "counts": summary["counts"],
                        "min_dt": summary["min_dt"],
                        "max_dt": summary["max_dt"],
                        "batch_started": started,
                    }
                )
                return

            if path == "/api/add-records":
                records = body.get("records", [])
                run_now = bool(body.get("run_now", True))
                disable_date_filter = bool(body.get("disable_date_filter", False))

                summary = build_csv_from_records(records)
                ts_tag = datetime.now(SHANGHAI_TZ).strftime("%Y%m%d_%H%M%S")
                safe_name = f"manual_{ts_tag}.csv"
                hdfs_path = hdfs_upload_bytes(safe_name, summary["normalized_csv"].encode("utf-8"))

                started = False
                if run_now:
                    started = start_batch_job(
                        f"{HDFS_DEFAULT_FS}{HDFS_RAW_DIR}",
                        disable_date_filter=disable_date_filter,
                    )

                self._send_json(
                    {
                        "ok": True,
                        "filename": safe_name,
                        "hdfs_path": hdfs_path,
                        "rows": summary["rows"],
                        "counts": summary["counts"],
                        "min_dt": summary["min_dt"],
                        "max_dt": summary["max_dt"],
                        "batch_started": started,
                    }
                )
                return

            if path == "/api/run-batch":
                target_file = (body.get("target_file") or "").strip()
                disable_date_filter = bool(body.get("disable_date_filter", False))
                if target_file:
                    safe = sanitize_filename(target_file)
                    uri = f"{HDFS_DEFAULT_FS}{HDFS_RAW_DIR}/{safe}"
                else:
                    uri = f"{HDFS_DEFAULT_FS}{HDFS_RAW_DIR}"
                started = start_batch_job(uri, disable_date_filter=disable_date_filter)
                if not started:
                    self._send_json({"ok": False, "error": "当前已有批处理任务在运行中，请稍候"}, HTTPStatus.CONFLICT)
                    return
                self._send_json({"ok": True, "input_uri": uri})
                return

            if path == "/api/delete-file":
                filename = body.get("filename", "")
                deleted = hdfs_delete_file(filename)
                self._send_json({"ok": deleted, "filename": sanitize_filename(filename)})
                return

            self._send_json({"error": "未知接口"}, HTTPStatus.NOT_FOUND)
        except ValueError as exc:
            self._send_json({"ok": False, "error": str(exc)}, HTTPStatus.BAD_REQUEST)
        except Exception as exc:
            self._send_json({"ok": False, "error": str(exc)}, HTTPStatus.INTERNAL_SERVER_ERROR)


def main() -> None:
    server = ThreadingHTTPServer(("0.0.0.0", PORT), ImporterHandler)
    print(f"Taobao DW Data Importer listening on http://0.0.0.0:{PORT}", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
