import { z } from "zod";
const connection = (protocols: string[]) =>
  z.string().refine((value) => {
    if (!URL.canParse(value)) return false;
    const url = new URL(value);
    return (
      protocols.includes(url.protocol) && Boolean(url.hostname) && !url.hash
    );
  });
const stores = z.object({
  DATABASE_URL: connection(["postgres:", "postgresql:"]),
  REDIS_URL: connection(["redis:", "rediss:"]),
});
export type StoreConfig = z.infer<typeof stores>;
export function readStores(env: NodeJS.ProcessEnv) {
  const result = stores.safeParse(env);
  if (!result.success)
    throw new Error(
      "Invalid store configuration for " +
        result.error.issues.map((i) => i.path[0]).join(", "),
    );
  return result.data;
}
