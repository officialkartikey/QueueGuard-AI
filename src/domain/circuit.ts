export class CircuitOpen extends Error {}
// Each dependency owns a circuit. A late request from an older generation
// cannot close a newer circuit while its single probe is in flight.
export function circuit(
  threshold = 3,
  cooldownMs = 15000,
  now = () => performance.now(),
) {
  let failures = 0,
    epoch = 0;
  let until: number | null = null;
  return async function run<T>(
    operation: () => Promise<T>,
    count: (error: unknown) => boolean = () => true,
  ): Promise<T> {
    const generation = epoch;
    if (until !== null) {
      if (now() < until) throw new CircuitOpen();
      until = Infinity;
    }
    try {
      const result = await operation();
      if (epoch === generation) {
        until = null;
        failures = 0;
      }
      return result;
    } catch (error) {
      if (generation === epoch) {
        if (!count(error)) {
          failures = 0;
          until = null;
        } else if (++failures >= threshold) {
          until = now() + cooldownMs;
          epoch++;
        }
      }
      throw error;
    }
  };
}
