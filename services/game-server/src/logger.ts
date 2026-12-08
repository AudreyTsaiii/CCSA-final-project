// One JSON object per line on stdout (contracts/services.schema.json#/$defs/logLine).
export type Level = 'debug' | 'info' | 'warn' | 'error';
export type Log = (level: Level, msg: string, fields?: Record<string, unknown>) => void;

const ORDER: Record<Level, number> = { debug: 0, info: 1, warn: 2, error: 3 };

export function createLogger(opts: { pod: string; component: string; version: string; level: string }, write: (s: string) => unknown = (s) => process.stdout.write(s)): Log {
  const min = ORDER[(opts.level in ORDER ? opts.level : 'info') as Level];
  return (level, msg, fields = {}) => {
    if (ORDER[level] < min) return;
    const line = { ts: new Date().toISOString(), level, msg, pod: opts.pod, component: opts.component, version: opts.version, ...fields };
    write(`${JSON.stringify(line)}\n`);
  };
}
