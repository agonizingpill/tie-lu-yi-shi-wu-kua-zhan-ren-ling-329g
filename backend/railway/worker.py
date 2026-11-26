import json
import logging
import sys
import time
from pathlib import Path

from railway.config import HEARTBEAT, QUEUE
from railway.db import redis
from railway.services.recall import (queued_search_id, rank_search, record_failure,
                                     record_list_failure, rerank_list, stale_rerank)

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("rail.worker")


def parse_job(raw):
    try:
        payload = json.loads(raw)
    except ValueError:
        payload = raw
    if isinstance(payload, dict):
        try:
            return "rerank", int(payload["search"]), int(payload["revision"])
        except (KeyError, TypeError, ValueError):
            log.warning("无法识别的重算任务：%r", raw)
            return None
    try:
        return "rank", int(payload), None
    except (TypeError, ValueError):
        log.warning("无法识别的检索任务：%r", raw)
        return None


def recovered_job():
    stale = stale_rerank()
    if stale:
        return "rerank", stale[0], stale[1]
    search_id = queued_search_id()
    return ("rank", search_id, None) if search_id is not None else None


def worker_loop():
    while True:
        job = None
        try:
            redis.set(HEARTBEAT, "ready", ex=15)
            if not Path("/exchange").is_dir():
                raise RuntimeError("共享交接卷未挂载")
            entry = redis.brpop(QUEUE, timeout=2)
            job = parse_job(entry[1]) if entry else recovered_job()
            if job is None:
                continue
            if job[0] == "rerank":
                rerank_list(job[1], job[2])
            else:
                rank_search(job[1])
        except Exception:
            log.exception("检索 worker 处理失败")
            if job is not None:
                try:
                    if job[0] == "rerank":
                        record_list_failure(job[1], job[2])
                    else:
                        record_failure(job[1])
                except Exception:
                    log.exception("检索状态回写失败")
            time.sleep(2)


if __name__ == "__main__":
    if "--health" in sys.argv:
        sys.exit(0 if redis.get(HEARTBEAT) == "ready" else 1)
    worker_loop()
