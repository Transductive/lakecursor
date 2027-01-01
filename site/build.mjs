// Standalone Zola build. Release packaging supplies the available Java API slugs.
import { execFileSync } from 'node:child_process';
import { copyFileSync, cpSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { downloads, prepareGuides } from './guides.mjs';

process.chdir(fileURLToPath(new URL('../', import.meta.url)));
const [mode, ...readers] = process.argv.slice(2);
if (mode !== undefined && (mode !== '--release' || !readers.length)) {
  throw Error('Run node site/build.mjs for a preview or use the SDK packaging task');
}
const output = resolve(mode === '--release' ? 'dist/site' : 'dist/site-preview');
const root = mkdtempSync(join(tmpdir(), 'lakecursor-zola-'));
try {
  for (const path of ['content', 'static', 'templates', 'zola.toml']) {
    cpSync(join('site', path), join(root, path), { recursive: true });
  }
  prepareGuides(root, readers);
  execFileSync('zola', ['build', '--output-dir', output, '--force'], { cwd: root, stdio: 'inherit' });
  mkdirSync(join(output, 'files'), { recursive: true });
  for (const file of downloads) copyFileSync(file, join(output, 'files', basename(file)));
} finally {
  rmSync(root, { recursive: true, force: true });
}
