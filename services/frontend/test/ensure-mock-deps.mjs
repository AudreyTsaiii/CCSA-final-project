// The integration tests start tools/mock-ws in-process; it needs its own node_modules.
// make test installs projects in path order (services/ before tools/), so install here if missing.
import { existsSync } from 'node:fs';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const dir = fileURLToPath(new URL('../../../tools/mock-ws/', import.meta.url));
if (!existsSync(`${dir}node_modules/ws`)) {
  execFileSync('npm', ['ci', '--no-audit', '--no-fund'], { cwd: dir, stdio: 'inherit' });
}
