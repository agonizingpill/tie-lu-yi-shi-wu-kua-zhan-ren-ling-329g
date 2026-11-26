import json
from datetime import timedelta

from fastapi import HTTPException
from psycopg.types.json import Jsonb
from redis.exceptions import RedisError

from railway.config import QUEUE
from railway.db import connect, redis
from railway.enums import ListState, SearchState
from railway.models.searches import (WINDOW_AFTER_DAYS, WINDOW_BEFORE_DAYS, get_search, hits,
                                     unclaimed_covering)


def check_scope(search, user):
    if user["station_code"] and search["entered_at"] != user["station_code"]:
        raise HTTPException(403, "跨站检索单需到受理站查看")


def create_search(body, user):
    with connect() as db:
        search = db.execute("""
            INSERT INTO search_slips (category, color, description, travel_on, train_no, entered_at, entered_by)
            VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING id, status
        """, (body.category, body.color, body.description, body.travel_on, body.train_no,
              user["station_code"], user["email"])).fetchone()
    try:
        redis.lpush(QUEUE, search["id"])
    except RedisError:
        # Persistent queued rows are recovered by the worker when Redis becomes reachable.
        pass
    return search


def detailed_search(search_id, user):
    with connect() as db:
        search = get_search(db, search_id)
        check_scope(search, user)
        revision = search["active_revision"]
        pending = db.execute("""
            SELECT 1 FROM rank_lists WHERE search_id = %s AND state = 'building'
        """, (search_id,)).fetchone()
        return {"search": search, "candidates": hits(db, search_id, revision) if revision else [],
                "pending": bool(pending)}


def queued_search_id():
    with connect() as db:
        row = db.execute("""
            SELECT id FROM search_slips WHERE status = 'queued' AND queued_at < now() - interval '5 seconds'
            ORDER BY queued_at LIMIT 1
        """).fetchone()
        return row and row["id"]


def stale_rerank():
    with connect() as db:
        row = db.execute("""
            SELECT search_id, revision FROM rank_lists
            WHERE state = 'building' AND created_at < now() - interval '5 seconds'
            ORDER BY created_at LIMIT 1
        """).fetchone()
        return row and (row["search_id"], row["revision"])


def window_bags(db, travel_on):
    return db.execute("""
        SELECT seal_id, category, color, description, train_no FROM sealed_bags
        WHERE state = 'sealed' AND found_on BETWEEN %s AND %s ORDER BY seal_id LIMIT 3000
    """, (travel_on - timedelta(days=WINDOW_BEFORE_DAYS),
          travel_on + timedelta(days=WINDOW_AFTER_DAYS))).fetchall()


def rank_candidates(db, search):
    from railway.services.encoding import ALGORITHM, DIMENSIONS, score_clues

    bags = window_bags(db, search["travel_on"])
    candidates = score_clues(search, bags)
    summary = Jsonb({"algorithm": ALGORITHM, "dimensions": DIMENSIONS, "compared": len(bags),
                     "returned": len(candidates), "usable": sum(hit["auditable"] for hit in candidates),
                     "collision_slots": sum(hit["collision_slots"] for hit in candidates)})
    return candidates, summary


def store_hits(db, search_id, revision, candidates):
    with db.cursor() as cursor:
        cursor.executemany("""
            INSERT INTO recall_hits (search_id, revision, seal_id, rank, score, exact_features, collision_slots, auditable)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """, [(search_id, revision, hit["seal_id"], rank, hit["score"], hit["exact_features"],
               hit["collision_slots"], hit["auditable"]) for rank, hit in enumerate(candidates, 1)])


def rank_search(search_id):
    with connect() as db:
        search = get_search(db, search_id, lock=True)
        if search["status"] != SearchState.QUEUED:
            return
        candidates, summary = rank_candidates(db, search)
        db.execute("""
            INSERT INTO rank_lists (search_id, revision, state, model_summary, activated_at)
            VALUES (%s, 1, 'active', %s, now())
        """, (search_id, summary))
        store_hits(db, search_id, 1, candidates)
        db.execute("""
            UPDATE search_slips SET status = 'ranked', active_revision = 1, model_summary = %s WHERE id = %s
        """, (summary, search_id))


def stage_reranks(db, found_on, trigger_seal_id):
    staged = []
    for search in unclaimed_covering(db, found_on):
        revision = db.execute("""
            SELECT COALESCE(MAX(revision), 0) + 1 AS next FROM rank_lists WHERE search_id = %s
        """, (search["id"],)).fetchone()["next"]
        db.execute("""
            INSERT INTO rank_lists (search_id, revision, trigger_seal_id) VALUES (%s, %s, %s)
        """, (search["id"], revision, trigger_seal_id))
        staged.append((search["id"], revision))
    return staged


def enqueue_rerank(search_id, revision):
    try:
        redis.lpush(QUEUE, json.dumps({"search": search_id, "revision": revision}))
    except RedisError:
        # Building lists are persistent; the worker sweep recovers them when Redis is reachable.
        pass


def rerank_list(search_id, revision):
    with connect() as db:
        search = get_search(db, search_id, lock=True)
        listing = db.execute("""
            SELECT state FROM rank_lists WHERE search_id = %s AND revision = %s FOR UPDATE
        """, (search_id, revision)).fetchone()
        if not listing or listing["state"] != ListState.BUILDING:
            return
        candidates, summary = rank_candidates(db, search)
        store_hits(db, search_id, revision, candidates)
        claimed = db.execute("SELECT 1 FROM claims WHERE search_id = %s", (search_id,)).fetchone()
        current = search["active_revision"] or 0
        if search["status"] == SearchState.RANKED and not claimed and revision > current:
            db.execute("UPDATE rank_lists SET state = 'expired' WHERE search_id = %s AND state = 'active'",
                       (search_id,))
            db.execute("""
                UPDATE rank_lists SET state = 'active', activated_at = now(), model_summary = %s
                WHERE search_id = %s AND revision = %s
            """, (summary, search_id, revision))
            db.execute("""
                UPDATE search_slips SET active_revision = %s, model_summary = %s WHERE id = %s
            """, (revision, summary, search_id))
        else:
            # A newer list already took effect or the slip was claimed meanwhile: this late result is void.
            db.execute("""
                UPDATE rank_lists SET state = 'expired', model_summary = %s
                WHERE search_id = %s AND revision = %s
            """, (summary, search_id, revision))


def record_failure(search_id):
    with connect() as db:
        db.execute("""
            UPDATE search_slips SET status = 'failed'
            WHERE id = %s AND status = 'queued'
        """, (search_id,))


def record_list_failure(search_id, revision):
    with connect() as db:
        db.execute("""
            UPDATE rank_lists SET state = 'failed'
            WHERE search_id = %s AND revision = %s AND state = 'building'
        """, (search_id, revision))
