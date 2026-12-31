BEGIN;
CREATE TYPE "RecoveryStatus" AS ENUM ('pending','quarantined','replayed','recovered','replay_failed','cancelled');
ALTER TABLE "DeadLetterRecord"
 ADD COLUMN status "RecoveryStatus" NOT NULL DEFAULT 'pending',
 ADD COLUMN revision INTEGER NOT NULL DEFAULT 1,
 ADD COLUMN fingerprint TEXT,
 ADD COLUMN "queueName" TEXT;

-- Also support legacy producers during a rolling upgrade.
CREATE FUNCTION qg_failure_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 SELECT q.name, encode(sha256(convert_to(j.handler || ':' || j."handlerVersion" || ':' || NEW.reason, 'UTF8')), 'hex')
 INTO NEW."queueName", NEW.fingerprint
 FROM "Job" j JOIN "Queue" q ON q.id=j."queueId" AND q."tenantId"=j."tenantId"
 WHERE j.id=NEW."jobId" AND j."tenantId"=NEW."tenantId";
 RETURN NEW;
END $$;
CREATE TRIGGER qg_fill_identity BEFORE INSERT OR UPDATE OF reason ON "DeadLetterRecord"
 FOR EACH ROW EXECUTE FUNCTION qg_failure_identity();
UPDATE "DeadLetterRecord" SET reason=reason;
UPDATE "DeadLetterRecord" d SET status=CASE c.state
 WHEN 'succeeded' THEN 'recovered' WHEN 'dead' THEN 'replay_failed'
 WHEN 'cancelled' THEN 'cancelled' ELSE 'replayed' END::"RecoveryStatus"
 FROM "Job" c WHERE c."tenantId"=d."tenantId" AND c."parentId"=d."jobId";
ALTER TABLE "DeadLetterRecord" ALTER COLUMN fingerprint SET NOT NULL, ALTER COLUMN "queueName" SET NOT NULL;
CREATE INDEX "DeadLetterRecord_tenantId_fingerprint_idx" ON "DeadLetterRecord"("tenantId",fingerprint);
CREATE INDEX "DeadLetterRecord_tenantId_status_createdAt_id_idx" ON "DeadLetterRecord"("tenantId",status,"createdAt",id);

CREATE INDEX "AuditLog_dlq_target" ON "AuditLog"("tenantId","targetId","createdAt");

-- Only an approved replay transaction may link a new child.
CREATE FUNCTION qg_check_replay() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF NOT EXISTS (
   SELECT 1 FROM "DeadLetterRecord" d JOIN "Job" j ON j.id=d."jobId" AND j."tenantId"=d."tenantId"
   WHERE d."tenantId"=NEW."tenantId" AND d."jobId"=NEW."parentId" AND d.status='replayed'
   AND j.state='dead' AND j."rootId"=NEW."rootId"
 ) THEN
   RAISE EXCEPTION 'Replay requires an approved dead letter' USING ERRCODE='23514';
 END IF;
 RETURN NEW;
END $$;
CREATE TRIGGER qg_check_child BEFORE INSERT ON "Job"
 FOR EACH ROW WHEN (NEW."parentId" IS NOT NULL) EXECUTE FUNCTION qg_check_replay();

-- This also covers acknowledgements from workers started before the migration.
CREATE FUNCTION qg_replay_outcome() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 UPDATE "DeadLetterRecord" SET status=CASE NEW.state
 WHEN 'succeeded' THEN 'recovered' WHEN 'dead' THEN 'replay_failed'
 ELSE 'cancelled' END::"RecoveryStatus"
 WHERE "tenantId"=NEW."tenantId" AND "jobId"=NEW."parentId" AND status='replayed';
 RETURN NEW;
END $$;
CREATE TRIGGER qg_child_outcome AFTER UPDATE OF state ON "Job"
 FOR EACH ROW WHEN (NEW."parentId" IS NOT NULL AND NEW.state IN ('succeeded','dead','cancelled'))
 EXECUTE FUNCTION qg_replay_outcome();
COMMIT;
