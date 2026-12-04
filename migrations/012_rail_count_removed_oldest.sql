-- Pieces removed from the oldest tag by change tag, clearance, or rag.
-- Existing counts retain zero; no production rows are rewritten.
ALTER TABLE rail_count ADD COLUMN removed_oldest_qty INTEGER NOT NULL DEFAULT 0
    CHECK (removed_oldest_qty >= 0);
