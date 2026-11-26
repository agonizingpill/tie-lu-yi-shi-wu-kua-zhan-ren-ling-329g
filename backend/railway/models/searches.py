from fastapi import HTTPException

WINDOW_BEFORE_DAYS = 1
WINDOW_AFTER_DAYS = 2


def get_search(db, search_id, *, lock=False):
    suffix = " FOR UPDATE" if lock else ""
    search = db.execute("SELECT * FROM search_slips WHERE id = %s" + suffix, (search_id,)).fetchone()
    if not search:
        raise HTTPException(404, "未找到线索单")
    return search


def hits(db, search_id, revision):
    return db.execute("""
        SELECT h.revision, h.seal_id, h.score, h.rank, h.exact_features, h.collision_slots, h.auditable,
               b.category, b.color, b.train_no, b.state AS bag_state, b.current_station
        FROM recall_hits h JOIN sealed_bags b USING (seal_id)
        WHERE h.search_id = %s AND h.revision = %s ORDER BY h.rank
    """, (search_id, revision)).fetchall()


def visible_to(db, user):
    return db.execute("""
        SELECT id, category, color, description, travel_on, train_no, entered_at, status, model_summary
        FROM search_slips WHERE entered_at = COALESCE(%s, entered_at) ORDER BY id DESC LIMIT 100
    """, (user["station_code"],)).fetchall()


def unclaimed_covering(db, found_on):
    # Locks the slips in id order so concurrent late intakes stage revisions serially.
    return db.execute("""
        SELECT s.id FROM search_slips s
        WHERE s.status = 'ranked'
          AND %s::date BETWEEN s.travel_on - %s::integer AND s.travel_on + %s::integer
          AND NOT EXISTS (SELECT 1 FROM claims c WHERE c.search_id = s.id)
        ORDER BY s.id FOR UPDATE
    """, (found_on, WINDOW_BEFORE_DAYS, WINDOW_AFTER_DAYS)).fetchall()
