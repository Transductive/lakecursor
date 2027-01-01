// Render an unpublished preview with the same ordered sources as xtask.
// Javadoc, download assembly and final link checks belong to the full SDK job.
import { cpSync, existsSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join, posix } from 'node:path';

const source = readFileSync('xtask/src/site.rs', 'utf8');
const entries = source.match(/const GUIDES:[^\n]*\n([\s\S]+?)\n\];/);
if (!entries) throw Error('Cannot find the field guide manifest');
const guides = entries[1].trim().split('\n').map(line => {
  const tuple = line.trim().match(/^\((.*)\),$/);
  if (!tuple) throw Error('Unexpected guide entry: ' + line);
  return JSON.parse('[' + tuple[1] + ']');
});

const root = process.argv[2];
cpSync('site', root, { recursive: true });
for (const [i, [category, slug, title, description, file]] of guides.entries()) {
  const text = readFileSync(file, 'utf8').replace(/^[^\n]*\n/, '');
  const body = text.replace(/\]\(([^)]+)\)/g, (link, url) => {
    if (/^(?:#|https?:|@\/|api\/|files\/)/.test(url)) return link;
    const target = posix.join(dirname(file), url);
    const guide = guides.find(g => g[4] === target);
    if (guide) return '](@/docs/' + guide[1] + '.md)';
    if (!existsSync(target)) throw Error('Missing link from ' + file + ' to ' + url);
    return link;
  });
  const header = [
    '+++', 'title = ' + JSON.stringify(title), 'description = ' + JSON.stringify(description),
    'weight = ' + (i + 1), '[extra]', 'category = ' + JSON.stringify(category),
    'first = ' + (guides[i - 1]?.[0] !== category), 'api = ""', '+++', ''
  ].join('\n');
  writeFileSync(join(root, 'content/docs', slug + '.md'), header + body);
}
console.log('Prepared ' + guides.length + ' guide pages');
