import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { join, posix } from 'node:path';

const base = 'https://transductive.github.io/lakecursor/';
const repo = 'https://github.com/Transductive/lakecursor/blob/main/';
export const downloads = ['compose.yaml', 'proto/lakecursor.proto', 'proto/reader-v1.jsonl', 'deploy/lakecursor.conf'];

function localPath(path) {
  if (path.includes('\\') || path.includes(':') || path.startsWith('/') ||
      path.split('/').includes('..') || posix.normalize(path) !== path) {
    throw Error('Invalid repository path: ' + path);
  }
  return path;
}

export function guideIndex(guides, readers) {
  if (!Array.isArray(guides) || !guides.length) throw Error('Empty guide manifest');
  const sources = new Map();
  const slugs = new Set();
  for (const entry of guides) {
    const { slug, source } = entry;
    for (const key of ['category', 'slug', 'title', 'description', 'source']) {
      if (typeof entry[key] !== 'string' || !entry[key].trim()) throw Error('Missing guide ' + key);
    }
    if (!/^[a-z0-9][a-z0-9.-]*$/.test(slug) || slugs.has(slug)) throw Error('Invalid or duplicate slug: ' + slug);
    if (!localPath(source).endsWith('.md') || sources.has(source)) throw Error('Invalid or duplicate source: ' + source);
    slugs.add(slug);
    sources.set(source, slug);
  }
  for (const reader of readers) {
    if (!slugs.has(reader)) throw Error('Missing guide for SDK reader: ' + reader);
  }
  return sources;
}

export function guideLink(sources, file, url) {
  if (/^(?:#|https?:|@\/)/.test(url)) return url;
  if (/^(?:api|files)\//.test(url)) return base + url;
  const [path, fragment = ''] = url.split(/(?=#)/, 2);
  const target = localPath(posix.join(posix.dirname(file), path));
  if (sources.has(target)) return '@/docs/' + sources.get(target) + '.md' + fragment;
  if (!existsSync(target)) throw Error('Missing link from ' + file + ' to ' + url);
  if (target.startsWith('site/static/')) return base + target.slice('site/static/'.length) + fragment;
  if (downloads.includes(target)) return base + 'files/' + posix.basename(target) + fragment;
  return repo + target + fragment;
}

export function prepareGuides(root, readers) {
  const guides = JSON.parse(readFileSync('site/guides.json', 'utf8'));
  const sources = guideIndex(guides, readers);
  for (const [i, { category, slug, title, description, source }] of guides.entries()) {
    const text = readFileSync(source, 'utf8');
    if (!/^# .+\r?\n/.test(text)) throw Error('Missing Markdown title: ' + source);
    const body = text.slice(text.indexOf('\n') + 1).replace(/\]\(([^)]+)\)/g,
      (_, url) => '](' + guideLink(sources, source, url) + ')');
    const header = [
      '+++', 'title = ' + JSON.stringify(title), 'description = ' + JSON.stringify(description),
      'weight = ' + (i + 1), '[extra]', 'category = ' + JSON.stringify(category),
      'first = ' + (guides[i - 1]?.category !== category),
      'api = ' + JSON.stringify(readers.includes(slug) ? slug : ''), '+++', ''
    ].join('\n');
    writeFileSync(join(root, 'content/docs', slug + '.md'), header + body);
  }
  console.log('Prepared ' + guides.length + ' guide pages');
}
