import type { Job } from "@prisma/client";
import type { Redis } from "ioredis";
import { z } from "zod";

export function keys(tenantId: string, queueId: string) {
  return ["ready", "delayed", "versions", "owners", "leases", "members"].map(
    (s) => "qg:v1:{" + tenantId + "|" + queueId + "}:" + s,
  );
}
const clock = `
local t=redis.call('TIME')
local now=t[1]*1000+math.floor(t[2]/1000)
`;
// The version comparison is lexical to preserve all 64 bits.
const project =
  clock +
  `
local id,v,state,member,priority,due,token=unpack(ARGV)
local old=redis.call('HGET',KEYS[3],id)
if old and old>v then return 0 end
local owner=redis.call('HGET',KEYS[4],id)
local live=tonumber(redis.call('ZSCORE',KEYS[5],id) or '0')>now
if old==v and state=='queued' and owner and live then return 0 end
if state~='running' or owner~=token or not live then
 redis.call('HDEL',KEYS[4],id)
 redis.call('ZREM',KEYS[5],id)
end
local prev=redis.call('HGET',KEYS[6],id)
if prev then redis.call('ZREM',KEYS[1],prev) end
redis.call('HDEL',KEYS[6],id)
redis.call('ZREM',KEYS[2],id)
redis.call('HSET',KEYS[3],id,v)
if state=='queued' then
 redis.call('HSET',KEYS[6],id,member)
 redis.call('ZADD',KEYS[1],-tonumber(priority),member)
elseif state=='scheduled' or state=='retry_wait' then
 redis.call('ZADD',KEYS[2],due,id)
end
return 1
`;
const claim =
  clock +
  `
local member=redis.call('ZRANGE',KEYS[1],0,0)[1]
if not member then return nil end
local id=string.sub(member,-36)
local v=redis.call('HGET',KEYS[3],id)
redis.call('ZREM',KEYS[1],member)
if not v or redis.call('HGET',KEYS[6],id)~=member or redis.call('HEXISTS',KEYS[4],id)==1 then return nil end
redis.call('HDEL',KEYS[6],id)
redis.call('HSET',KEYS[4],id,ARGV[1])
redis.call('ZADD',KEYS[5],now+30000,id)
return {id,v}
`;
export function projection(redis: Redis) {
  return {
    async put(j: Job) {
      const due = j.dueAt.getTime();
      await redis.eval(
        project,
        6,
        ...keys(j.tenantId, j.queueId),
        j.id,
        String(j.version).padStart(20, "0"),
        j.state,
        String(due).padStart(16, "0") + ":" + j.id,
        j.priority,
        due,
        j.activeToken ?? "",
      );
    },
    async reserve(tenantId: string, queueId: string, token: string) {
      const value = await redis.eval(
        claim,
        6,
        ...keys(tenantId, queueId),
        token,
      );
      return z
        .tuple([z.uuid(), z.string().regex(/^\d{20}$/)])
        .nullable()
        .parse(value);
    },
    async release(tenant: string, queue: string, id: string, token: string) {
      await redis.eval(
        `if redis.call('HGET',KEYS[4],ARGV[1])==ARGV[2] then
 redis.call('HDEL',KEYS[4],ARGV[1])
 redis.call('ZREM',KEYS[5],ARGV[1])
 end
 return 1`,
        6,
        ...keys(tenant, queue),
        id,
        token,
      );
    },
    async owns(j: Job, token: string) {
      return (
        (await redis.eval(
          clock +
            `return (redis.call('HGET',KEYS[4],ARGV[1])==ARGV[2] and tonumber(redis.call('ZSCORE',KEYS[5],ARGV[1]) or '0')>now) and 1 or 0`,
          6,
          ...keys(j.tenantId, j.queueId),
          j.id,
          token,
        )) === 1
      );
    },
  };
}
