CREATE TABLE IF NOT EXISTS rank_lists (
    search_id bigint NOT NULL REFERENCES search_slips(id),
    revision integer NOT NULL CHECK (revision > 0),
    state text NOT NULL DEFAULT 'building' CHECK (state IN ('building', 'active', 'expired', 'failed')),
    trigger_seal_id varchar(25) REFERENCES sealed_bags(seal_id),
    model_summary jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    activated_at timestamptz,
    PRIMARY KEY (search_id, revision)
);

CREATE UNIQUE INDEX IF NOT EXISTS single_active_list ON rank_lists (search_id) WHERE state = 'active';
CREATE INDEX IF NOT EXISTS building_list_sweep ON rank_lists (created_at) WHERE state = 'building';

INSERT INTO rank_lists (search_id, revision, state, activated_at)
    SELECT id, 1, 'active', now() FROM search_slips WHERE status = 'ranked'
    ON CONFLICT (search_id, revision) DO NOTHING;

ALTER TABLE search_slips ADD COLUMN IF NOT EXISTS active_revision integer;
UPDATE search_slips SET active_revision = 1 WHERE status = 'ranked' AND active_revision IS NULL;

ALTER TABLE recall_hits ADD COLUMN IF NOT EXISTS revision integer;
UPDATE recall_hits SET revision = 1 WHERE revision IS NULL;
ALTER TABLE recall_hits ALTER COLUMN revision SET NOT NULL;

ALTER TABLE claims ADD COLUMN IF NOT EXISTS revision integer;
UPDATE claims SET revision = 1 WHERE revision IS NULL;
ALTER TABLE claims ALTER COLUMN revision SET NOT NULL;

DO $rank_lists$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'claims_search_id_seal_id_fkey') THEN
        ALTER TABLE claims DROP CONSTRAINT claims_search_id_seal_id_fkey;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'recall_hits_search_id_rank_key') THEN
        ALTER TABLE recall_hits DROP CONSTRAINT recall_hits_search_id_rank_key;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_constraint
               WHERE conrelid = 'recall_hits'::regclass AND contype = 'p'
                 AND pg_get_constraintdef(oid) LIKE 'PRIMARY KEY (search_id, seal_id)%') THEN
        ALTER TABLE recall_hits DROP CONSTRAINT recall_hits_pkey;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'recall_hits'::regclass AND contype = 'p') THEN
        ALTER TABLE recall_hits ADD PRIMARY KEY (search_id, revision, seal_id);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'recall_hits_revision_rank_key') THEN
        ALTER TABLE recall_hits ADD CONSTRAINT recall_hits_revision_rank_key
            UNIQUE (search_id, revision, rank);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'recall_hits_list_fkey') THEN
        ALTER TABLE recall_hits ADD CONSTRAINT recall_hits_list_fkey
            FOREIGN KEY (search_id, revision) REFERENCES rank_lists (search_id, revision);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'claims_hit_fkey') THEN
        ALTER TABLE claims ADD CONSTRAINT claims_hit_fkey
            FOREIGN KEY (search_id, revision, seal_id)
            REFERENCES recall_hits (search_id, revision, seal_id);
    END IF;
END $rank_lists$;
