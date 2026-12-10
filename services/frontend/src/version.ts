// The release version shown in the top bar (contracts/services.md: VERSION, "shown in the UI for
// demo 4"). nginx writes the frontend pod's VERSION (the image tag) to /version.json when it
// starts. The page reads it at load, after every reconnect and every VERSION_POLL_MS, so a
// rolling update (demo 4, one tag for every image) shows the new tag without a reload.

export const VERSION_POLL_MS = 10_000;

/** The version in a /version.json body, or null if it is not a usable one. */
export function parseVersion(body: unknown): string | null {
  if (typeof body !== 'object' || body === null) return null;
  const v = (body as { version?: unknown }).version;
  if (typeof v !== 'string') return null;
  const s = v.trim();
  // an image tag: short SHA, maybe -dirty-<hash> or demo 4's -u<time>
  return /^[A-Za-z0-9._-]{1,64}$/.test(s) ? s : null;
}

/** Fetches /version.json; null when it is missing (vite dev server, mock) or unreadable. */
export async function fetchVersion(fetchFn: typeof fetch = fetch): Promise<string | null> {
  try {
    const r = await fetchFn('/version.json', { cache: 'no-store' });
    if (!r.ok) return null;
    return parseVersion(await r.json());
  } catch {
    return null;
  }
}
