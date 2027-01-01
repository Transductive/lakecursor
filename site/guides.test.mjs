import assert from 'node:assert/strict';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { guideIndex, guideLink } from './guides.mjs';

process.chdir(fileURLToPath(new URL('../', import.meta.url)));

const page = {
  category: 'Start here', slug: 'first', title: 'First', description: 'Get started.',
  source: 'docs/first.md'
};
const reader = { ...page, slug: 'flink', source: 'apache-flink/apache-iceberg/v2.0.x/README.md' };

test('nested guides resolve to Zola pages, including a section link', () => {
  const sources = guideIndex([page, reader], ['flink']);
  assert.equal(guideLink(sources, page.source, '../' + reader.source), '@/docs/flink.md');
  assert.equal(guideLink(sources, reader.source, '../../../docs/first.md#setup'), '@/docs/first.md#setup');
  assert.equal(guideLink(sources, page.source, '#setup'), '#setup');
  assert.equal(guideLink(sources, page.source, '../compose.yaml'),
    'https://transductive.github.io/lakecursor/files/compose.yaml');
  assert.match(guideLink(sources, page.source, '../site/static/site.css'), /lakecursor\/site\.css$/);
  assert.match(guideLink(sources, page.source, '../LICENSE'), /blob\/main\/LICENSE$/);
});

test('ambiguous chapters and missing SDK pages fail the build', () => {
  assert.throws(() => guideIndex([page, page], []), /duplicate slug/);
  assert.throws(() => guideIndex([page, { ...reader, source: page.source }], []), /duplicate source/);
  assert.throws(() => guideIndex([page], ['flink']), /Missing guide/);
  assert.throws(() => guideIndex([{ ...page, title: '' }], []), /Missing guide title/);
});

test('invalid paths and missing local targets fail before rendering', () => {
  assert.throws(() => guideIndex([{ ...page, slug: '../escape' }], []), /Invalid/);
  assert.throws(() => guideIndex([{ ...page, source: '../escape.md' }], []), /Invalid/);
  const sources = guideIndex([page], []);
  assert.throws(() => guideLink(sources, page.source, '../../escape'), /Invalid/);
  assert.throws(() => guideLink(sources, page.source, 'missing.md'), /Missing link/);
});
