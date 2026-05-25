#!/usr/bin/env python3
"""
Export ALL deployment conversations from ALL projects

Usage:
    python bulk_export_all_deployment_conversations.py

Configuration:
    ABACUS_API_KEY is read from the environment or a .env file in the project root.

Environment variables:
    EXPORT_DELAY_SECONDS    Pause between conversations (default: 0)
    EXPORT_MAX_RETRIES      Retries for rate limits / transient errors (default: 6)
    EXPORT_REQUEST_TIMEOUT_SECONDS  Per API call timeout (default: 90)
    EXPORT_HTML_TIMEOUT_SECONDS     HTML export timeout (default: 30)
    EXPORT_HTML_MAX_RETRIES         HTML export retries (default: 1)
    EXPORT_JSON_ONLY                Set to 1 to skip HTML export (JSON only)
    EXPORT_FORCE                    Set to 1 to re-export even if files already exist

Output:
    deployment_conversations_export/
    ├── export-status.log
    ├── export-html-failures.json   (created when HTML API calls fail)
    └── {project}/{deployment}/
        ├── {timestamp}__{name}__{id}.json
        └── {timestamp}__{name}__{id}.html

Re-running the script skips conversations already exported on disk.
With EXPORT_JSON_ONLY=1, a valid JSON file is enough to skip.
Otherwise both JSON and HTML must exist.
"""

import html as html_module
import json
import os
import re
import sys
import pathlib
import time
import multiprocessing as mp
from datetime import datetime

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent / "utils"))
from load_env import load_dotenv

load_dotenv()

from abacusai import ApiClient

_WINDOWS_INVALID = re.compile(r'[<>:"|?*]')
HEARTBEAT_SECONDS = 30
RATE_LIMIT_MARKERS = ("429", "rate limit", "too many requests", "throttl", "quota")
TRANSIENT_MARKERS = ("timeout", "connection", "temporarily unavailable", "503", "502")


def _worker_fetch_json(api_key: str, cid: str, out_path: str, error_queue: mp.Queue) -> None:
    try:
        client = ApiClient(api_key)
        full = client.get_deployment_conversation(deployment_conversation_id=cid)
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(full.to_dict(), f, ensure_ascii=False, indent=2)
    except Exception as exc:
        error_queue.put(str(exc))


def _worker_fetch_html(api_key: str, cid: str, out_path: str, error_queue: mp.Queue) -> None:
    try:
        client = ApiClient(api_key)
        export = client.export_deployment_conversation(deployment_conversation_id=cid)
        html = export.conversation_export_html
        if not html:
            html = (
                f"<html><body><h1>Empty Export</h1>"
                f"<p>Conversation ID: {cid}</p></body></html>"
            )
        with open(out_path, "w", encoding="utf-8") as f:
            f.write(html)
    except Exception as exc:
        error_queue.put(str(exc))


def sanitize_filename(name: str, max_len: int = 80) -> str:
    """Sanitize a string for use in filenames (cross-platform)."""
    name = name.replace("\\", "_").replace("/", "_").replace(" ", "_").replace(":", "-")
    name = name.replace("(", "").replace(")", "")
    name = _WINDOWS_INVALID.sub("", name)
    return name[:max_len]


def is_retryable_error(exc: Exception) -> bool:
    msg = str(exc).lower()
    return any(marker in msg for marker in RATE_LIMIT_MARKERS + TRANSIENT_MARKERS)


class StatusLogger:
    """Write timestamped progress to stdout and a log file."""

    def __init__(self, log_path: pathlib.Path):
        self.log_path = log_path
        self.start = time.time()
        self.last_heartbeat = self.start
        log_path.parent.mkdir(parents=True, exist_ok=True)
        self.log("Export started")

    def log(self, message: str):
        line = f"{datetime.now().isoformat(timespec='seconds')} {message}"
        with open(self.log_path, "a", encoding="utf-8") as f:
            f.write(line + "\n")
        print(message, flush=True)

    def heartbeat(self, context: str):
        now = time.time()
        if now - self.last_heartbeat >= HEARTBEAT_SECONDS:
            elapsed = int(now - self.start)
            self.log(f"HEARTBEAT elapsed={elapsed}s {context}")
            self.last_heartbeat = now

    def progress(self, idx: int, total: int, action: str, detail: str = ""):
        elapsed = time.time() - self.start
        rate = idx / elapsed if elapsed > 0 else 0
        remaining = total - idx
        eta = int(remaining / rate) if rate > 0 else 0
        suffix = f" {detail}" if detail else ""
        self.log(
            f"[{idx}/{total}] {action}{suffix} "
            f"(elapsed={int(elapsed)}s eta={eta}s)"
        )


def scan_existing_exports(out_dir: pathlib.Path) -> dict[str, dict[str, pathlib.Path]]:
    """Map conversation IDs to existing json/html files in a deployment folder."""
    existing: dict[str, dict[str, pathlib.Path]] = {}
    if not out_dir.exists():
        return existing

    for path in out_dir.iterdir():
        if path.suffix not in (".json", ".html"):
            continue
        parts = path.stem.rsplit("__", 1)
        if len(parts) != 2:
            continue
        cid = parts[1]
        existing.setdefault(cid, {})[path.suffix[1:]] = path
    return existing


def file_is_valid(path: pathlib.Path) -> bool:
    return path.exists() and path.stat().st_size > 0


def run_isolated_job(
    target,
    api_key: str,
    cid: str,
    out_path: pathlib.Path,
    timeout_seconds: float,
    description: str,
) -> None:
    ctx = mp.get_context("spawn")
    error_queue = ctx.Queue()
    process = ctx.Process(
        target=target,
        args=(api_key, cid, str(out_path), error_queue),
    )
    process.start()
    process.join(timeout_seconds)
    if process.is_alive():
        process.kill()
        process.join(5)
        if process.is_alive():
            process.terminate()
            process.join(5)
        raise TimeoutError(f"{description} timed out after {timeout_seconds:.0f}s")
    if not error_queue.empty():
        raise RuntimeError(error_queue.get())
    if process.exitcode not in (0, None):
        raise RuntimeError(f"{description} subprocess failed (exit {process.exitcode})")
    if not file_is_valid(out_path):
        raise RuntimeError(f"{description} produced no output file")


def call_with_retry(
    job: str,
    api_key: str,
    cid: str,
    out_path: pathlib.Path,
    logger: StatusLogger,
    description: str,
    max_retries: int,
    timeout_seconds: float,
) -> None:
    target = _worker_fetch_json if job == "json" else _worker_fetch_html
    delay = 2.0
    for attempt in range(max_retries):
        try:
            logger.log(f"  -> {description} ...")
            run_isolated_job(target, api_key, cid, out_path, timeout_seconds, description)
            return
        except Exception as exc:
            if attempt == max_retries - 1 or not is_retryable_error(exc):
                raise
            logger.log(
                f"Retryable error on {description} "
                f"(attempt {attempt + 1}/{max_retries}, waiting {delay:.0f}s): {exc}"
            )
            time.sleep(delay)
            delay = min(delay * 2, 120)
    raise RuntimeError(f"Unreachable retry loop for {description}")


def load_html_failures(path: pathlib.Path) -> dict[str, str]:
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (json.JSONDecodeError, OSError):
        return {}


def record_html_failure(path: pathlib.Path, cid: str, reason: str) -> None:
    failures = load_html_failures(path)
    failures[cid] = reason
    path.write_text(json.dumps(failures, indent=2), encoding="utf-8")


def extract_message_text(entry: dict) -> str:
    text = entry.get("text") or ""
    if text:
        return str(text)
    parts = []
    for segment in entry.get("segments") or []:
        if isinstance(segment, dict):
            nested = segment.get("segment")
            if isinstance(nested, dict) and nested.get("text"):
                parts.append(str(nested["text"]))
            elif isinstance(nested, str) and nested:
                parts.append(nested)
            elif segment.get("title"):
                parts.append(str(segment["title"]))
    return "\n".join(parts)


def render_html_from_json(json_path: pathlib.Path, cid: str, title: str) -> str:
    data = json.loads(json_path.read_text(encoding="utf-8"))
    history = data.get("history") or []
    parts = [
        "<!DOCTYPE html>",
        "<html><head><meta charset='utf-8'>",
        f"<title>{html_module.escape(title)}</title>",
        "<style>",
        "body{font-family:sans-serif;max-width:900px;margin:40px auto;padding:20px;}",
        "h1{color:#333;} h3{color:#666;margin-top:20px;}",
        "pre{background:#f5f5f5;padding:15px;border-radius:5px;overflow-x:auto;white-space:pre-wrap;}",
        ".note{background:#fff3cd;padding:12px;border-radius:5px;margin-bottom:20px;}",
        "hr{border:none;border-top:1px solid #ddd;margin:20px 0;}",
        "</style></head><body>",
        f"<h1>{html_module.escape(title)}</h1>",
        "<div class='note'>Local fallback HTML rendered from JSON export. "
        "The Abacus HTML export API did not return for this conversation.</div>",
        f"<p><em>Conversation ID: {html_module.escape(cid)}</em></p>",
        "<hr/>",
    ]
    for entry in history:
        role = html_module.escape(str(entry.get("role") or "unknown"))
        text = html_module.escape(extract_message_text(entry))
        if not text:
            continue
        parts.append(f"<h3>{role}</h3>")
        parts.append(f"<pre>{text}</pre>")
        parts.append("<hr/>")
    parts.append("</body></html>")
    return "\n".join(parts)


def write_fallback_html(
    json_path: pathlib.Path,
    html_path: pathlib.Path,
    cid: str,
    title: str,
    logger: StatusLogger,
    idx: int,
    total: int,
) -> bool:
    if not json_path.exists():
        return False
    try:
        rendered = render_html_from_json(json_path, cid, title)
        html_path.write_text(rendered, encoding="utf-8")
        logger.log(
            f"[{idx}/{total}] HTML fallback saved from JSON {html_path.name}"
        )
        return True
    except Exception as exc:
        logger.log(f"[{idx}/{total}] HTML fallback render failed {cid}: {exc}")
        return False


def export_conversation(
    api_key: str,
    convo,
    base: pathlib.Path,
    logger: StatusLogger,
    idx: int,
    total: int,
    *,
    need_json: bool,
    need_html: bool,
    max_retries: int,
    html_max_retries: int,
    timeout_seconds: float,
    html_timeout_seconds: float,
    html_failures_path: pathlib.Path,
    html_failures: dict[str, str],
    force_export: bool,
):
    cid = convo.deployment_conversation_id
    title = getattr(convo, "name", "Untitled") or "Untitled"
    json_ok = not need_json
    html_ok = not need_html

    if need_json or need_html:
        logger.progress(idx, total, "START", f"{cid} {title[:50]}")
    else:
        logger.log(f"[{idx}/{total}] SKIP {cid} (already complete)")
        return True, True

    if need_json:
        try:
            t0 = time.time()
            call_with_retry(
                "json",
                api_key,
                cid,
                pathlib.Path(f"{base}.json"),
                logger,
                f"{cid} json",
                max_retries,
                timeout_seconds,
            )
            json_ok = True
            logger.log(f"[{idx}/{total}] JSON saved ({time.time() - t0:.1f}s) {base.name}.json")
        except Exception as exc:
            logger.log(f"[{idx}/{total}] JSON failed {cid}: {exc}")
            try:
                with open(f"{base}.json", "w", encoding="utf-8") as f:
                    json.dump(convo.to_dict(), f, ensure_ascii=False, indent=2)
                json_ok = True
                logger.log(
                    f"[{idx}/{total}] JSON fallback saved (list metadata only) {base.name}.json"
                )
            except Exception as fallback_error:
                logger.log(f"[{idx}/{total}] JSON fallback failed {cid}: {fallback_error}")

    if need_html:
        json_path = pathlib.Path(f"{base}.json")
        html_path = pathlib.Path(f"{base}.html")

        if (
            not force_export
            and cid in html_failures
            and json_path.exists()
        ):
            logger.log(
                f"[{idx}/{total}] SKIP API html for {cid} "
                f"(previously failed: {html_failures[cid][:60]})"
            )
            if file_is_valid(html_path) or write_fallback_html(
                json_path, html_path, cid, title, logger, idx, total
            ):
                html_ok = True
        else:
            try:
                t0 = time.time()
                call_with_retry(
                    "html",
                    api_key,
                    cid,
                    html_path,
                    logger,
                    f"{cid} html",
                    html_max_retries,
                    html_timeout_seconds,
                )
                html_ok = True
                logger.log(
                    f"[{idx}/{total}] HTML saved ({time.time() - t0:.1f}s) {base.name}.html"
                )
            except Exception as exc:
                logger.log(f"[{idx}/{total}] HTML failed {cid}: {exc}")
                record_html_failure(html_failures_path, cid, str(exc))
                html_failures[cid] = str(exc)
                if write_fallback_html(
                    json_path, html_path, cid, title, logger, idx, total
                ):
                    html_ok = True

    return json_ok, html_ok


def main():
    API_KEY = os.environ.get("ABACUS_API_KEY")
    if not API_KEY:
        raise ValueError(
            "ABACUS_API_KEY is required (set in the environment or in .env at the project root)"
        )

    delay_seconds = float(os.environ.get("EXPORT_DELAY_SECONDS", "0"))
    max_retries = int(os.environ.get("EXPORT_MAX_RETRIES", "6"))
    request_timeout = float(os.environ.get("EXPORT_REQUEST_TIMEOUT_SECONDS", "90"))
    html_timeout = float(os.environ.get("EXPORT_HTML_TIMEOUT_SECONDS", "30"))
    html_max_retries = int(os.environ.get("EXPORT_HTML_MAX_RETRIES", "1"))
    json_only = os.environ.get("EXPORT_JSON_ONLY", "").strip() in ("1", "true", "yes")
    force_export = os.environ.get("EXPORT_FORCE", "").strip() in ("1", "true", "yes")

    OUT_BASE = pathlib.Path("deployment_conversations_export")
    OUT_BASE.mkdir(parents=True, exist_ok=True)
    html_failures_path = OUT_BASE / "export-html-failures.json"
    html_failures = load_html_failures(html_failures_path)
    logger = StatusLogger(OUT_BASE / "export-status.log")

    if force_export:
        logger.log("EXPORT_FORCE=1: re-exporting all conversations")
    elif json_only:
        logger.log("Resume enabled: skipping conversations that already have JSON")
    else:
        logger.log("Resume enabled: skipping conversations with both JSON and HTML")
    if html_failures and not force_export and not json_only:
        logger.log(
            f"HTML API failures remembered for {len(html_failures)} conversation(s); "
            "will use JSON fallback instead of retrying API"
        )
    if json_only:
        logger.log(f"Request timeout: {request_timeout:.0f}s json")
    else:
        logger.log(f"Request timeout: {request_timeout:.0f}s json, {html_timeout:.0f}s html")

    logger.log("Connecting to Abacus.AI API...")
    client = ApiClient(API_KEY)

    projects = client.list_projects()
    logger.log(f"Found {len(projects)} project(s)")

    total_exported = 0
    total_failed = 0
    total_skipped = 0
    total_convos = 0

    for p in projects:
        project_id = p.project_id
        project_name = sanitize_filename(p.name or f"project_{project_id}")

        logger.log(f"Project: {p.name} ({project_id})")

        try:
            deployments = client.list_deployments(project_id=project_id)

            if not deployments:
                logger.log("  No deployments")
                continue

            for d in deployments:
                deploy_id = d.deployment_id
                deploy_name = sanitize_filename(d.name or f"deployment_{deploy_id}")

                logger.log(f"  Deployment: {d.name} ({deploy_id})")

                try:
                    convos = client.list_deployment_conversations(deployment_id=deploy_id)

                    if not convos:
                        logger.log("    No conversations")
                        continue

                    total_convos += len(convos)
                    OUT = OUT_BASE / project_name / f"{deploy_name}_{deploy_id}"
                    OUT.mkdir(parents=True, exist_ok=True)

                    existing = scan_existing_exports(OUT)
                    if json_only:
                        already_complete = sum(
                            1
                            for files in existing.values()
                            if "json" in files and file_is_valid(files["json"])
                        )
                    else:
                        already_complete = sum(
                            1
                            for files in existing.values()
                            if "json" in files
                            and "html" in files
                            and file_is_valid(files["json"])
                            and file_is_valid(files["html"])
                        )
                    logger.log(
                        f"    Found {len(convos)} conversation(s), "
                        f"{already_complete} already complete on disk"
                    )

                    deploy_exported = 0
                    deploy_skipped = 0
                    deploy_failed = 0

                    for idx, c in enumerate(convos, 1):
                        cid = c.deployment_conversation_id
                        cname = sanitize_filename(getattr(c, "name", f"convo_{cid}"))
                        stamp = sanitize_filename(getattr(c, "created_at", str(time.time())))
                        base = OUT / f"{stamp}__{cname}__{cid}"

                        logger.heartbeat(
                            f"working on {idx}/{len(convos)} in {d.name}"
                        )

                        files = existing.get(cid, {})
                        has_json = "json" in files and file_is_valid(files["json"])
                        has_html = "html" in files and file_is_valid(files["html"])

                        if json_only:
                            is_complete = has_json
                        else:
                            is_complete = has_json and has_html

                        if not force_export and is_complete:
                            deploy_skipped += 1
                            total_skipped += 1
                            logger.log(f"[{idx}/{len(convos)}] SKIP {cid} (complete)")
                            continue

                        need_json = force_export or not has_json
                        need_html = not json_only and (force_export or not has_html)

                        json_ok, html_ok = export_conversation(
                            API_KEY,
                            c,
                            base,
                            logger,
                            idx,
                            len(convos),
                            need_json=need_json,
                            need_html=need_html,
                            max_retries=max_retries,
                            html_max_retries=html_max_retries,
                            timeout_seconds=request_timeout,
                            html_timeout_seconds=html_timeout,
                            html_failures_path=html_failures_path,
                            html_failures=html_failures,
                            force_export=force_export,
                        )

                        if json_only:
                            saved = json_ok
                            partial = False
                        else:
                            saved = json_ok and html_ok
                            partial = json_ok or html_ok

                        if saved:
                            deploy_exported += 1
                            total_exported += 1
                        elif partial:
                            deploy_exported += 1
                            total_exported += 1
                            logger.log(
                                f"[{idx}/{len(convos)}] PARTIAL {cid} "
                                f"json={'ok' if json_ok else 'missing'} "
                                f"html={'ok' if html_ok else 'missing'}"
                            )
                        else:
                            deploy_failed += 1
                            total_failed += 1

                        if delay_seconds > 0 and idx < len(convos):
                            time.sleep(delay_seconds)

                    logger.log(
                        f"    Deployment complete: {deploy_exported} saved, "
                        f"{deploy_skipped} skipped, {deploy_failed} failed -> {OUT.resolve()}"
                    )

                except Exception as exc:
                    logger.log(f"    Error listing conversations: {exc}")

        except Exception as exc:
            logger.log(f"  Error listing deployments: {exc}")

    elapsed = int(time.time() - logger.start)
    logger.log("=" * 60)
    logger.log(f"EXPORT COMPLETE in {elapsed}s")
    logger.log(f"Conversations listed: {total_convos}")
    logger.log(f"Newly saved or updated: {total_exported}")
    logger.log(f"Skipped (already complete): {total_skipped}")
    logger.log(f"Fully failed: {total_failed}")
    logger.log(f"Output directory: {OUT_BASE.resolve()}")
    logger.log(f"Status log: {(OUT_BASE / 'export-status.log').resolve()}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\nExport interrupted by user.", flush=True)
        print(
            "Re-run the same command to resume from where it stopped.",
            flush=True,
        )
        print("Partial export is in: deployment_conversations_export/", flush=True)
    except Exception as exc:
        print(f"\nError: {exc}", flush=True)
        import traceback
        traceback.print_exc()
        sys.exit(1)
