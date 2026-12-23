BEGIN;
-- CreateSchema
CREATE SCHEMA IF NOT EXISTS "public";

-- CreateEnum
CREATE TYPE "JobState" AS ENUM ('scheduled', 'queued', 'running', 'retry_wait', 'dead', 'succeeded', 'cancelled');

-- CreateEnum
CREATE TYPE "AttemptOutcome" AS ENUM ('running', 'succeeded', 'failed', 'expired');

-- CreateEnum
CREATE TYPE "AnalysisStatus" AS ENUM ('pending', 'running', 'ready', 'rejected', 'failed');

-- CreateEnum
CREATE TYPE "EffectState" AS ENUM ('pending', 'done', 'unknown');

-- CreateTable
CREATE TABLE "Tenant" (
    "id" UUID NOT NULL,
    "createdAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "name" TEXT NOT NULL,
    "enabled" BOOLEAN NOT NULL DEFAULT true,

    CONSTRAINT "Tenant_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "User" (
    "id" UUID NOT NULL,
    "createdAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "tenantId" UUID NOT NULL,
    "issuer" TEXT NOT NULL,
    "subject" TEXT NOT NULL,
    "roles" TEXT[],
    "enabled" BOOLEAN NOT NULL DEFAULT true,

    CONSTRAINT "User_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "ApiKey" (
    "id" UUID NOT NULL,
    "createdAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "tenantId" UUID NOT NULL,
    "digest" TEXT NOT NULL,
    "label" TEXT NOT NULL,
    "expiresAt" TIMESTAMPTZ,
    "revokedAt" TIMESTAMPTZ,
    "userId" UUID NOT NULL,

    CONSTRAINT "ApiKey_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "Queue" (
    "id" UUID NOT NULL,
    "createdAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "tenantId" UUID NOT NULL,
    "name" TEXT NOT NULL,
    "paused" BOOLEAN NOT NULL DEFAULT false,
    "policy" JSONB NOT NULL DEFAULT '{}',

    CONSTRAINT "Queue_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "Worker" (
    "id" UUID NOT NULL,
    "createdAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "tenantId" UUID NOT NULL,
    "name" TEXT NOT NULL,
    "lastSeenAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "stoppedAt" TIMESTAMPTZ,

    CONSTRAINT "Worker_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "Job" (
    "id" UUID NOT NULL,
    "createdAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "tenantId" UUID NOT NULL,
    "handler" TEXT NOT NULL,
    "handlerVersion" INTEGER NOT NULL DEFAULT 1,
    "payload" JSONB NOT NULL,
    "policy" JSONB NOT NULL,
    "state" "JobState" NOT NULL,
    "priority" INTEGER NOT NULL DEFAULT 0,
    "version" BIGINT NOT NULL DEFAULT 1,
    "attemptCount" INTEGER NOT NULL DEFAULT 0,
    "maxAttempts" INTEGER NOT NULL DEFAULT 5,
    "dueAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "activeToken" UUID,
    "leaseUntil" TIMESTAMPTZ,
    "result" JSONB,
    "errorCode" TEXT,
    "updatedAt" TIMESTAMPTZ NOT NULL,
    "finishedAt" TIMESTAMPTZ,
    "queueId" UUID NOT NULL,
    "rootId" UUID NOT NULL,
    "parentId" UUID,

    CONSTRAINT "Job_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "JobAttempt" (
    "id" UUID NOT NULL,
    "createdAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "tenantId" UUID NOT NULL,
    "number" INTEGER NOT NULL,
    "deadline" TIMESTAMPTZ NOT NULL,
    "endedAt" TIMESTAMPTZ,
    "outcome" "AttemptOutcome" NOT NULL,
    "errorCode" TEXT,
    "sanitizedDetail" TEXT,
    "jobId" UUID NOT NULL,
    "workerId" UUID NOT NULL,

    CONSTRAINT "JobAttempt_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "JobEvent" (
    "id" UUID NOT NULL,
    "createdAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "tenantId" UUID NOT NULL,
    "version" BIGINT NOT NULL,
    "kind" TEXT NOT NULL,
    "data" JSONB NOT NULL,
    "jobId" UUID NOT NULL,

    CONSTRAINT "JobEvent_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "OutboxEvent" (
    "id" UUID NOT NULL,
    "createdAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "tenantId" UUID NOT NULL,
    "dispatchToken" UUID,
    "dispatchUntil" TIMESTAMPTZ,
    "publishedAt" TIMESTAMPTZ,
    "nextTryAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "failures" INTEGER NOT NULL DEFAULT 0,
    "eventId" UUID NOT NULL,

    CONSTRAINT "OutboxEvent_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "DeadLetterRecord" (
    "id" UUID NOT NULL,
    "createdAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "tenantId" UUID NOT NULL,
    "reason" TEXT NOT NULL,
    "detail" JSONB NOT NULL,
    "jobId" UUID NOT NULL,

    CONSTRAINT "DeadLetterRecord_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "RecoveryRecommendation" (
    "id" UUID NOT NULL,
    "createdAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "tenantId" UUID NOT NULL,
    "model" TEXT NOT NULL,
    "promptVersion" TEXT NOT NULL,
    "status" "AnalysisStatus" NOT NULL DEFAULT 'pending',
    "owner" UUID,
    "leaseUntil" TIMESTAMPTZ,
    "tries" INTEGER NOT NULL DEFAULT 0,
    "nextTryAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "recommendation" JSONB,
    "updatedAt" TIMESTAMPTZ NOT NULL,
    "deadLetterId" UUID NOT NULL,

    CONSTRAINT "RecoveryRecommendation_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "AuditLog" (
    "id" UUID NOT NULL,
    "createdAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "tenantId" UUID NOT NULL,
    "action" TEXT NOT NULL,
    "targetId" UUID NOT NULL,
    "requestId" VARCHAR(64) NOT NULL,
    "reason" TEXT NOT NULL,
    "userId" UUID NOT NULL,

    CONSTRAINT "AuditLog_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "IdempotencyRecord" (
    "id" UUID NOT NULL,
    "createdAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "tenantId" UUID NOT NULL,
    "operation" TEXT NOT NULL,
    "key" VARCHAR(128) NOT NULL,
    "canonicalHash" TEXT NOT NULL,
    "response" JSONB NOT NULL,
    "jobId" UUID NOT NULL,

    CONSTRAINT "IdempotencyRecord_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "Effect" (
    "id" UUID NOT NULL,
    "createdAt" TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "tenantId" UUID NOT NULL,
    "step" TEXT NOT NULL,
    "state" "EffectState" NOT NULL,
    "providerRef" TEXT,
    "updatedAt" TIMESTAMPTZ NOT NULL,
    "rootId" UUID NOT NULL,

    CONSTRAINT "Effect_pkey" PRIMARY KEY ("id")
);

-- CreateIndex
CREATE UNIQUE INDEX "Tenant_name_key" ON "Tenant"("name");

-- CreateIndex
CREATE UNIQUE INDEX "User_tenantId_id_key" ON "User"("tenantId", "id");

-- CreateIndex
CREATE UNIQUE INDEX "User_tenantId_issuer_subject_key" ON "User"("tenantId", "issuer", "subject");

-- CreateIndex
CREATE UNIQUE INDEX "ApiKey_digest_key" ON "ApiKey"("digest");

-- CreateIndex
CREATE INDEX "ApiKey_tenantId_userId_idx" ON "ApiKey"("tenantId", "userId");

-- CreateIndex
CREATE UNIQUE INDEX "ApiKey_tenantId_id_key" ON "ApiKey"("tenantId", "id");

-- CreateIndex
CREATE UNIQUE INDEX "Queue_tenantId_id_key" ON "Queue"("tenantId", "id");

-- CreateIndex
CREATE UNIQUE INDEX "Queue_tenantId_name_key" ON "Queue"("tenantId", "name");

-- CreateIndex
CREATE INDEX "Worker_tenantId_lastSeenAt_idx" ON "Worker"("tenantId", "lastSeenAt");

-- CreateIndex
CREATE UNIQUE INDEX "Worker_tenantId_id_key" ON "Worker"("tenantId", "id");

-- CreateIndex
CREATE UNIQUE INDEX "Job_activeToken_key" ON "Job"("activeToken");

-- CreateIndex
CREATE INDEX "Job_tenantId_queueId_state_priority_dueAt_id_idx" ON "Job"("tenantId", "queueId", "state", "priority" DESC, "dueAt", "id");

-- CreateIndex
CREATE INDEX "Job_tenantId_queueId_state_createdAt_id_idx" ON "Job"("tenantId", "queueId", "state", "createdAt", "id");

-- CreateIndex
CREATE INDEX "Job_state_dueAt_id_idx" ON "Job"("state", "dueAt", "id");

-- CreateIndex
CREATE INDEX "Job_state_leaseUntil_idx" ON "Job"("state", "leaseUntil");

-- CreateIndex
CREATE INDEX "Job_updatedAt_id_idx" ON "Job"("updatedAt", "id");

-- CreateIndex
CREATE INDEX "Job_tenantId_queueId_idx" ON "Job"("tenantId", "queueId");

-- CreateIndex
CREATE INDEX "Job_tenantId_rootId_idx" ON "Job"("tenantId", "rootId");

-- CreateIndex
CREATE INDEX "Job_tenantId_parentId_idx" ON "Job"("tenantId", "parentId");

-- CreateIndex
CREATE UNIQUE INDEX "Job_tenantId_id_key" ON "Job"("tenantId", "id");

-- CreateIndex
CREATE UNIQUE INDEX "Job_tenantId_parentId_key" ON "Job"("tenantId", "parentId");

-- CreateIndex
CREATE INDEX "JobAttempt_createdAt_idx" ON "JobAttempt"("createdAt");

-- CreateIndex
CREATE INDEX "JobAttempt_tenantId_jobId_idx" ON "JobAttempt"("tenantId", "jobId");

-- CreateIndex
CREATE INDEX "JobAttempt_tenantId_workerId_idx" ON "JobAttempt"("tenantId", "workerId");

-- CreateIndex
CREATE UNIQUE INDEX "JobAttempt_tenantId_id_key" ON "JobAttempt"("tenantId", "id");

-- CreateIndex
CREATE UNIQUE INDEX "JobAttempt_tenantId_jobId_number_key" ON "JobAttempt"("tenantId", "jobId", "number");

-- CreateIndex
CREATE INDEX "JobEvent_tenantId_createdAt_idx" ON "JobEvent"("tenantId", "createdAt");

-- CreateIndex
CREATE INDEX "JobEvent_tenantId_jobId_idx" ON "JobEvent"("tenantId", "jobId");

-- CreateIndex
CREATE UNIQUE INDEX "JobEvent_tenantId_id_key" ON "JobEvent"("tenantId", "id");

-- CreateIndex
CREATE UNIQUE INDEX "JobEvent_tenantId_jobId_version_key" ON "JobEvent"("tenantId", "jobId", "version");

-- CreateIndex
CREATE INDEX "OutboxEvent_publishedAt_nextTryAt_id_idx" ON "OutboxEvent"("publishedAt", "nextTryAt", "id");

-- CreateIndex
CREATE INDEX "OutboxEvent_tenantId_eventId_idx" ON "OutboxEvent"("tenantId", "eventId");

-- CreateIndex
CREATE UNIQUE INDEX "OutboxEvent_tenantId_id_key" ON "OutboxEvent"("tenantId", "id");

-- CreateIndex
CREATE UNIQUE INDEX "OutboxEvent_tenantId_eventId_key" ON "OutboxEvent"("tenantId", "eventId");

-- CreateIndex
CREATE INDEX "DeadLetterRecord_tenantId_createdAt_id_idx" ON "DeadLetterRecord"("tenantId", "createdAt", "id");

-- CreateIndex
CREATE INDEX "DeadLetterRecord_tenantId_jobId_idx" ON "DeadLetterRecord"("tenantId", "jobId");

-- CreateIndex
CREATE UNIQUE INDEX "DeadLetterRecord_tenantId_id_key" ON "DeadLetterRecord"("tenantId", "id");

-- CreateIndex
CREATE UNIQUE INDEX "DeadLetterRecord_tenantId_jobId_key" ON "DeadLetterRecord"("tenantId", "jobId");

-- CreateIndex
CREATE INDEX "RecoveryRecommendation_status_nextTryAt_idx" ON "RecoveryRecommendation"("status", "nextTryAt");

-- CreateIndex
CREATE INDEX "RecoveryRecommendation_tenantId_deadLetterId_idx" ON "RecoveryRecommendation"("tenantId", "deadLetterId");

-- CreateIndex
CREATE UNIQUE INDEX "RecoveryRecommendation_tenantId_id_key" ON "RecoveryRecommendation"("tenantId", "id");

-- CreateIndex
CREATE UNIQUE INDEX "RecoveryRecommendation_tenantId_deadLetterId_model_promptVe_key" ON "RecoveryRecommendation"("tenantId", "deadLetterId", "model", "promptVersion");

-- CreateIndex
CREATE INDEX "AuditLog_tenantId_createdAt_id_idx" ON "AuditLog"("tenantId", "createdAt", "id");

-- CreateIndex
CREATE INDEX "AuditLog_tenantId_userId_idx" ON "AuditLog"("tenantId", "userId");

-- CreateIndex
CREATE UNIQUE INDEX "AuditLog_tenantId_id_key" ON "AuditLog"("tenantId", "id");

-- CreateIndex
CREATE INDEX "IdempotencyRecord_tenantId_jobId_idx" ON "IdempotencyRecord"("tenantId", "jobId");

-- CreateIndex
CREATE UNIQUE INDEX "IdempotencyRecord_tenantId_id_key" ON "IdempotencyRecord"("tenantId", "id");

-- CreateIndex
CREATE UNIQUE INDEX "IdempotencyRecord_tenantId_operation_key_key" ON "IdempotencyRecord"("tenantId", "operation", "key");

-- CreateIndex
CREATE INDEX "Effect_tenantId_rootId_idx" ON "Effect"("tenantId", "rootId");

-- CreateIndex
CREATE UNIQUE INDEX "Effect_tenantId_id_key" ON "Effect"("tenantId", "id");

-- CreateIndex
CREATE UNIQUE INDEX "Effect_tenantId_rootId_step_key" ON "Effect"("tenantId", "rootId", "step");

-- AddForeignKey
ALTER TABLE "User" ADD CONSTRAINT "User_tenantId_fkey" FOREIGN KEY ("tenantId") REFERENCES "Tenant"("id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "ApiKey" ADD CONSTRAINT "ApiKey_tenantId_fkey" FOREIGN KEY ("tenantId") REFERENCES "Tenant"("id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "ApiKey" ADD CONSTRAINT "ApiKey_tenantId_userId_fkey" FOREIGN KEY ("tenantId", "userId") REFERENCES "User"("tenantId", "id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "Queue" ADD CONSTRAINT "Queue_tenantId_fkey" FOREIGN KEY ("tenantId") REFERENCES "Tenant"("id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "Worker" ADD CONSTRAINT "Worker_tenantId_fkey" FOREIGN KEY ("tenantId") REFERENCES "Tenant"("id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "Job" ADD CONSTRAINT "Job_tenantId_fkey" FOREIGN KEY ("tenantId") REFERENCES "Tenant"("id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "Job" ADD CONSTRAINT "Job_tenantId_queueId_fkey" FOREIGN KEY ("tenantId", "queueId") REFERENCES "Queue"("tenantId", "id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "Job" ADD CONSTRAINT "Job_tenantId_rootId_fkey" FOREIGN KEY ("tenantId", "rootId") REFERENCES "Job"("tenantId", "id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "Job" ADD CONSTRAINT "Job_tenantId_parentId_fkey" FOREIGN KEY ("tenantId", "parentId") REFERENCES "Job"("tenantId", "id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "JobAttempt" ADD CONSTRAINT "JobAttempt_tenantId_fkey" FOREIGN KEY ("tenantId") REFERENCES "Tenant"("id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "JobAttempt" ADD CONSTRAINT "JobAttempt_tenantId_jobId_fkey" FOREIGN KEY ("tenantId", "jobId") REFERENCES "Job"("tenantId", "id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "JobAttempt" ADD CONSTRAINT "JobAttempt_tenantId_workerId_fkey" FOREIGN KEY ("tenantId", "workerId") REFERENCES "Worker"("tenantId", "id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "JobEvent" ADD CONSTRAINT "JobEvent_tenantId_fkey" FOREIGN KEY ("tenantId") REFERENCES "Tenant"("id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "JobEvent" ADD CONSTRAINT "JobEvent_tenantId_jobId_fkey" FOREIGN KEY ("tenantId", "jobId") REFERENCES "Job"("tenantId", "id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "OutboxEvent" ADD CONSTRAINT "OutboxEvent_tenantId_fkey" FOREIGN KEY ("tenantId") REFERENCES "Tenant"("id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "OutboxEvent" ADD CONSTRAINT "OutboxEvent_tenantId_eventId_fkey" FOREIGN KEY ("tenantId", "eventId") REFERENCES "JobEvent"("tenantId", "id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "DeadLetterRecord" ADD CONSTRAINT "DeadLetterRecord_tenantId_fkey" FOREIGN KEY ("tenantId") REFERENCES "Tenant"("id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "DeadLetterRecord" ADD CONSTRAINT "DeadLetterRecord_tenantId_jobId_fkey" FOREIGN KEY ("tenantId", "jobId") REFERENCES "Job"("tenantId", "id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "RecoveryRecommendation" ADD CONSTRAINT "RecoveryRecommendation_tenantId_fkey" FOREIGN KEY ("tenantId") REFERENCES "Tenant"("id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "RecoveryRecommendation" ADD CONSTRAINT "RecoveryRecommendation_tenantId_deadLetterId_fkey" FOREIGN KEY ("tenantId", "deadLetterId") REFERENCES "DeadLetterRecord"("tenantId", "id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "AuditLog" ADD CONSTRAINT "AuditLog_tenantId_fkey" FOREIGN KEY ("tenantId") REFERENCES "Tenant"("id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "AuditLog" ADD CONSTRAINT "AuditLog_tenantId_userId_fkey" FOREIGN KEY ("tenantId", "userId") REFERENCES "User"("tenantId", "id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "IdempotencyRecord" ADD CONSTRAINT "IdempotencyRecord_tenantId_fkey" FOREIGN KEY ("tenantId") REFERENCES "Tenant"("id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "IdempotencyRecord" ADD CONSTRAINT "IdempotencyRecord_tenantId_jobId_fkey" FOREIGN KEY ("tenantId", "jobId") REFERENCES "Job"("tenantId", "id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "Effect" ADD CONSTRAINT "Effect_tenantId_fkey" FOREIGN KEY ("tenantId") REFERENCES "Tenant"("id") ON DELETE RESTRICT ON UPDATE NO ACTION;

-- AddForeignKey
ALTER TABLE "Effect" ADD CONSTRAINT "Effect_tenantId_rootId_fkey" FOREIGN KEY ("tenantId", "rootId") REFERENCES "Job"("tenantId", "id") ON DELETE RESTRICT ON UPDATE NO ACTION;

CREATE UNIQUE INDEX "single_running_attempt" ON "JobAttempt" ("jobId") WHERE outcome='running';
ALTER TABLE "Job" ADD CONSTRAINT "job_valid" CHECK (
 version>0 AND "handlerVersion">0 AND "maxAttempts">0 AND "attemptCount" BETWEEN 0 AND "maxAttempts"
 AND (("parentId" IS NULL AND "rootId"=id) OR ("parentId" IS NOT NULL AND "parentId"<>id AND "rootId"<>id))
 AND ((state='running')=("activeToken" IS NOT NULL))
 AND ((state='running')=("leaseUntil" IS NOT NULL))
 AND ((state IN ('dead','cancelled','succeeded'))=("finishedAt" IS NOT NULL))
);
ALTER TABLE "JobAttempt" ADD CONSTRAINT "attempt_valid" CHECK (number>0 AND deadline>"createdAt" AND ((outcome='running')=("endedAt" IS NULL)) AND "endedAt">="createdAt");
ALTER TABLE "JobEvent" ADD CONSTRAINT "positive_version" CHECK (version>0);
ALTER TABLE "OutboxEvent" ADD CONSTRAINT "dispatch_valid" CHECK (failures>=0 AND (("dispatchToken" IS NULL)=("dispatchUntil" IS NULL)));
ALTER TABLE "RecoveryRecommendation" ADD CONSTRAINT "analysis_valid" CHECK (tries>=0 AND ((status='running')=(owner IS NOT NULL)) AND ((status='running')=("leaseUntil" IS NOT NULL)));
COMMIT;
