BEGIN;
-- Preserve every analysis, even when the same model reviews a failure again.
CREATE INDEX "analysis_history" ON "RecoveryRecommendation"("tenantId","deadLetterId","createdAt",id);
DROP INDEX "RecoveryRecommendation_tenantId_deadLetterId_model_promptVe_key";
COMMIT;
