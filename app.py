"""Flask drill page for the ordered parallel-gzip pipeline.

Run locally::

    python app.py
    gunicorn -w 1 --threads 16 --no-control-socket -b 0.0.0.0:8000 app:app

One process / one worker is required: job state lives in memory and the
compression slots are OS threads.
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path

from flask import Flask, jsonify, request, send_file, send_from_directory

from compressor import (
    BLOCK_COUNT,
    BLOCK_SIZE,
    COMPRESS_SLOTS,
    DEFAULT_LEVEL,
    MAX_BASE_DELAY_MS,
    MAX_DELAY_MS,
    MAX_LEVEL,
    MAX_STAGED,
    MAX_VOLUME_BYTES,
    MIN_LEVEL,
    SAMPLE,
    SAMPLE_SHA256,
    TOTAL_SIZE,
    VOLUME_COUNT,
    Conflict,
    JobError,
    JobManager,
    JobSettings,
    NotFound,
    SegmentWriter,
    gzip_size_for_level,
)

MAX_SLOW_BLOCKS = COMPRESS_SLOTS + MAX_STAGED

DATA_DIR = Path(os.environ.get("DRILL_DATA_DIR", Path(__file__).parent / "data")).resolve()
VOLUME_DIRS = [
    Path(os.environ.get("DRILL_VOLUME_A", DATA_DIR / "vol_a")).resolve(),
    Path(os.environ.get("DRILL_VOLUME_B", DATA_DIR / "vol_b")).resolve(),
]
# Download streaming chunk: memory stays flat no matter how big the gzip is.
STREAM_CHUNK = 64 * 1024
# The sample is deterministic, so the level-6 gzip size is known up front and
# can prefill the dual-volume quotas (combined exactly enough).
TYPICAL_GZ_SIZE = gzip_size_for_level(DEFAULT_LEVEL)

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 64 * 1024
app.json.ensure_ascii = False


def _prepare_data_dir(path: Path, volume_dirs: list[Path]) -> JobManager:
    """Prepare the data dir and volume dirs for a fresh process.

    Job state lives in memory, so archives and segments from a previous
    process are unreachable (their download URLs no longer resolve).  Clear
    them at startup; this also removes any ``.part`` file or segment left by
    a killed process.
    """
    jobs_dir = path / "jobs"
    if jobs_dir.exists():
        shutil.rmtree(jobs_dir, ignore_errors=True)
    jobs_dir.mkdir(parents=True, exist_ok=True)
    for vdir in volume_dirs:
        vjobs = Path(vdir) / "jobs"
        if vjobs.exists():
            shutil.rmtree(vjobs, ignore_errors=True)
        vjobs.mkdir(parents=True, exist_ok=True)
    return JobManager(path, volume_dirs)


manager = _prepare_data_dir(DATA_DIR, VOLUME_DIRS)


# --- validation -------------------------------------------------------------


def _parse_settings(payload: dict) -> JobSettings:
    if not isinstance(payload, dict):
        raise JobError("请求体必须是 JSON 对象")

    level_raw = payload.get("level", DEFAULT_LEVEL)
    if isinstance(level_raw, bool) or not isinstance(level_raw, int):
        raise JobError("compression level 必须是整数")
    if not (MIN_LEVEL <= level_raw <= MAX_LEVEL):
        raise JobError(f"compression level 必须在 {MIN_LEVEL}–{MAX_LEVEL} 之间")

    base_raw = payload.get("base_delay_ms", 0)
    if isinstance(base_raw, bool) or not isinstance(base_raw, int):
        raise JobError("base_delay_ms 必须是整数")
    if not (0 <= base_raw <= MAX_BASE_DELAY_MS):
        raise JobError(f"base_delay_ms 必须在 0–{MAX_BASE_DELAY_MS} 毫秒之间")

    slow_raw = payload.get("slow_blocks") or {}
    if not isinstance(slow_raw, dict):
        raise JobError("slow_blocks 必须是 {块号: 延迟毫秒} 对象")
    slow: dict[int, int] = {}
    for key, value in slow_raw.items():
        try:
            index = int(key)
        except (TypeError, ValueError):
            raise JobError(f"非法块号：{key!r}") from None
        if not (0 <= index < BLOCK_COUNT):
            raise JobError(f"块号必须在 0–{BLOCK_COUNT - 1} 之间")
        if isinstance(value, bool) or not isinstance(value, int):
            raise JobError("延迟必须是整数毫秒")
        if not (0 <= value <= MAX_DELAY_MS):
            raise JobError(f"延迟必须在 0–{MAX_DELAY_MS} 毫秒之间")
        if index in slow:
            raise JobError(f"块 {index} 重复设置")
        if value > 0:
            slow[index] = value
    if len(slow) > MAX_SLOW_BLOCKS:
        raise JobError(f"最多只能拖慢 {MAX_SLOW_BLOCKS} 个块，否则演练失去意义")

    fail_raw = payload.get("fail_write_at")
    fail_at = None
    if isinstance(fail_raw, bool):
        raise JobError("fail_write_at 必须是整数步号或留空")
    if fail_raw not in (None, "", 0, "0"):
        if not isinstance(fail_raw, int):
            raise JobError("fail_write_at 必须是整数步号或留空")
        if not (1 <= fail_raw <= BLOCK_COUNT):
            raise JobError(f"写盘失败步号必须在 1–{BLOCK_COUNT} 之间")
        fail_at = fail_raw

    vols_raw = payload.get("volumes")
    volumes = None
    if vols_raw is not None:
        if not isinstance(vols_raw, list) or len(vols_raw) != VOLUME_COUNT:
            raise JobError(
                f"volumes 必须是 {VOLUME_COUNT} 个卷可写字节数的数组，如 [60000, 50000]"
            )
        volumes = []
        for raw in vols_raw:
            if isinstance(raw, bool) or not isinstance(raw, int):
                raise JobError("卷可写字节数必须是整数")
            if not (0 <= raw <= MAX_VOLUME_BYTES):
                raise JobError(f"卷可写字节数必须在 0–{MAX_VOLUME_BYTES} 字节之间")
            volumes.append(raw)
        if not any(volumes):
            raise JobError("两卷可写字节数不能都为 0")

    return JobSettings(
        level=level_raw,
        base_delay_ms=base_raw,
        slow_blocks=slow,
        fail_write_at=fail_at,
        volumes=volumes,
    )


# --- pages ------------------------------------------------------------------


@app.get("/")
def index():
    templates_dir = Path(app.root_path) / app.template_folder
    return send_from_directory(templates_dir, "index.html")


@app.get("/api/meta")
def meta():
    return jsonify(
        {
            "block_count": BLOCK_COUNT,
            "block_size": BLOCK_SIZE,
            "total_size": TOTAL_SIZE,
            "compress_slots": COMPRESS_SLOTS,
            "max_staged": MAX_STAGED,
            "level_min": MIN_LEVEL,
            "level_max": MAX_LEVEL,
            "default_level": DEFAULT_LEVEL,
            "sample_sha256": SAMPLE_SHA256,
            "base_delay_max": MAX_BASE_DELAY_MS,
            "data_dir": str(DATA_DIR),
            "dual_volume": {
                "dirs": [str(d) for d in VOLUME_DIRS],
                "volume_count": VOLUME_COUNT,
                "max_volume_bytes": MAX_VOLUME_BYTES,
                "segment_bytes": SegmentWriter.SEGMENT_CAP,
                "typical_gz_size": TYPICAL_GZ_SIZE,
                # Combined exactly the level-6 gzip size: enough, with no slack.
                "suggested_volumes": [
                    TYPICAL_GZ_SIZE // 2,
                    TYPICAL_GZ_SIZE - TYPICAL_GZ_SIZE // 2,
                ],
            },
        }
    )


@app.get("/api/sample")
def sample():
    response = app.response_class(SAMPLE, mimetype="application/octet-stream")
    response.headers["Content-Disposition"] = "attachment; filename=backup-sample.bin"
    response.headers["Content-Length"] = str(len(SAMPLE))
    return response


# --- job API ----------------------------------------------------------------


@app.post("/api/jobs")
def create_job():
    payload = request.get_json(silent=True)
    if payload is None:
        payload = {}
    try:
        settings = _parse_settings(payload)
        job = manager.create(settings)
    except JobError as exc:
        status = 409 if isinstance(exc, Conflict) else 400
        return jsonify({"error": str(exc)}), status
    return jsonify(job.snapshot()), 201


@app.get("/api/jobs/<job_id>")
def get_job(job_id: str):
    try:
        job = manager.get(job_id)
    except NotFound as exc:
        return jsonify({"error": str(exc)}), 404
    return jsonify(job.snapshot())


@app.get("/api/jobs/latest")
def latest_job():
    latest = manager.latest()
    return jsonify({"latest": latest.snapshot() if latest else None})


@app.post("/api/jobs/<job_id>/fail-write")
def fail_job_write(job_id: str):
    """Arm a simulated disk failure on the next block write (live lever)."""
    try:
        job = manager.get(job_id)
    except NotFound as exc:
        return jsonify({"error": str(exc)}), 404
    if not job.request_write_failure():
        return jsonify({"error": "作业已结束，无法再触发写盘失败"}), 409
    return jsonify(job.snapshot())


@app.post("/api/jobs/<job_id>/cancel")
def cancel_job(job_id: str):
    try:
        job = manager.get(job_id)
    except NotFound as exc:
        return jsonify({"error": str(exc)}), 404
    job.cancel()
    if not job.wait(timeout=5):
        return jsonify({"error": "取消后线程未在 5 秒内退出"}), 500
    return jsonify(job.snapshot())


@app.get("/api/jobs/<job_id>/download")
def download_job(job_id: str):
    try:
        job = manager.get(job_id)
    except NotFound as exc:
        return jsonify({"error": str(exc)}), 404
    if not job.snapshot()["download_ready"]:
        return jsonify({"error": "作业未成功完成，没有可下载文件"}), 409
    if job.settings.volumes is not None:
        return _download_segments(job)
    path = job.final_path.resolve()
    if path.parent != job.job_dir.resolve() or not path.is_file():
        return jsonify({"error": "产物文件不存在"}), 404
    response = send_file(
        path,
        mimetype="application/gzip",
        as_attachment=True,
        download_name="backup.gz",
        max_age=0,
    )
    response.headers["Cache-Control"] = "no-store"
    response.headers["Content-Length"] = str(path.stat().st_size)
    return response


def _download_segments(job):
    """Stream a dual-volume job's segments back in order, as one gzip.

    The server stores only the segment files; they are read and yielded
    chunk by chunk, so memory use stays flat no matter how big the whole
    package is.
    """
    allowed = {(Path(d) / "jobs" / job.id).resolve() for d in job.volume_dirs}
    segments = []
    for path, _size in job.final_segments or []:
        resolved = Path(path).resolve()
        if resolved.parent not in allowed or not resolved.is_file():
            return jsonify({"error": "产物分段缺失"}), 404
        segments.append(resolved)
    if not segments:
        return jsonify({"error": "产物分段缺失"}), 404
    total = sum(p.stat().st_size for p in segments)

    def stream():
        for seg_path in segments:
            with seg_path.open("rb") as fh:
                while True:
                    chunk = fh.read(STREAM_CHUNK)
                    if not chunk:
                        break
                    yield chunk

    response = app.response_class(stream(), mimetype="application/gzip")
    response.headers["Content-Disposition"] = "attachment; filename=backup.gz"
    response.headers["Content-Length"] = str(total)
    response.headers["Cache-Control"] = "no-store"
    return response


@app.errorhandler(JobError)
def handle_job_error(exc: JobError):
    return jsonify({"error": str(exc)}), 400


@app.errorhandler(404)
def not_found(_exc):
    return jsonify({"error": "not found"}), 404


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), threaded=True)
