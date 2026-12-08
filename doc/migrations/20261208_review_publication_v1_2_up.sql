-- Explicit migration: inspect conflicting original identities before applying.
-- Run in one transaction during a maintenance window; never delete historical evidence.
DO $$ BEGIN
 IF EXISTS (SELECT 1 FROM review_batch WHERE is_original_first=TRUE GROUP BY anchor_date HAVING count(*)>1) THEN
  RAISE EXCEPTION 'conflicting original identities: inspect all statuses before migration';
 END IF;
END $$;
ALTER TABLE review_batch ADD COLUMN IF NOT EXISTS qualified_at TIMESTAMPTZ;
ALTER TABLE review_batch ADD COLUMN IF NOT EXISTS quant_sealed_at TIMESTAMPTZ;
ALTER TABLE review_batch ADD COLUMN IF NOT EXISTS digest_sealed_at TIMESTAMPTZ;
ALTER TABLE review_batch ADD COLUMN IF NOT EXISTS quant_manifest_sha256 VARCHAR(64);
ALTER TABLE review_batch ADD COLUMN IF NOT EXISTS digest_manifest_sha256 VARCHAR(64);
ALTER TABLE review_batch ADD COLUMN IF NOT EXISTS digest_key VARCHAR(64);
DROP INDEX IF EXISTS uk_review_batch_original;
CREATE UNIQUE INDEX uk_review_batch_original ON review_batch(anchor_date) WHERE is_original_first=TRUE;
CREATE UNIQUE INDEX IF NOT EXISTS uk_review_batch_digest ON review_batch(digest_key) WHERE digest_key IS NOT NULL;
CREATE OR REPLACE FUNCTION protect_review_sealed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='DELETE' THEN
  IF OLD.status IN ('QUANT_SEALED','PUBLISHED') THEN RAISE EXCEPTION 'sealed evidence cannot be deleted'; END IF;
  RETURN OLD;
 END IF;
 IF OLD.status IN ('QUANT_SEALED','PUBLISHED') THEN
  IF (NEW.facts,NEW.candidates,NEW.predictions,NEW.input_manifest,NEW.snapshot_id,
      NEW.batch_key,NEW.rules_hash,NEW.config_hash,NEW.code_hash,NEW.skill_hash,
      NEW.quant_manifest_sha256,NEW.qualified_at,NEW.quant_sealed_at,NEW.kind,
      NEW.first_batch_id,NEW.revision_of,NEW.is_original_first,NEW.anchor_date,NEW.cutoff_at)
     IS DISTINCT FROM
     (OLD.facts,OLD.candidates,OLD.predictions,OLD.input_manifest,OLD.snapshot_id,
      OLD.batch_key,OLD.rules_hash,OLD.config_hash,OLD.code_hash,OLD.skill_hash,
      OLD.quant_manifest_sha256,OLD.qualified_at,OLD.quant_sealed_at,OLD.kind,
      OLD.first_batch_id,OLD.revision_of,OLD.is_original_first,OLD.anchor_date,OLD.cutoff_at)
   OR NEW.status NOT IN ('QUANT_SEALED','PUBLISHED')
   OR (OLD.status='PUBLISHED' AND NEW.status!='PUBLISHED')
   OR (OLD.digest_key IS NOT NULL AND (NEW.digest_key,NEW.digest_manifest_sha256,NEW.digest_sealed_at,NEW.artifact_manifest)
       IS DISTINCT FROM (OLD.digest_key,OLD.digest_manifest_sha256,OLD.digest_sealed_at,OLD.artifact_manifest))
   OR (NEW.artifact_manifest->'quant') IS DISTINCT FROM (OLD.artifact_manifest->'quant')
   OR (NEW.artifact_manifest->'quant_validation') IS DISTINCT FROM (OLD.artifact_manifest->'quant_validation')
  THEN RAISE EXCEPTION 'sealed evidence is immutable'; END IF;
 END IF;
 RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS review_batch_immutable ON review_batch;
CREATE TRIGGER review_batch_immutable BEFORE UPDATE OR DELETE ON review_batch
 FOR EACH ROW EXECUTE FUNCTION protect_review_sealed();
CREATE OR REPLACE FUNCTION protect_review_verification() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 RAISE EXCEPTION 'verification versions are immutable; insert a new result version';
END $$;
DROP TRIGGER IF EXISTS review_verification_immutable ON review_verification_version;
CREATE TRIGGER review_verification_immutable BEFORE UPDATE OR DELETE ON review_verification_version
 FOR EACH ROW EXECUTE FUNCTION protect_review_verification();
