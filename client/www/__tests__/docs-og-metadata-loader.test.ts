import { readdirSync, readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import path from 'node:path';
import { test, expect } from 'vitest';

const require = createRequire(import.meta.url);
const markdocLoader = require('@markdoc/next.js/loader');
const docsOgMetadataLoader = require('../lib/docs-og-metadata-loader.js');

const www = path.resolve(__dirname, '..');
const app = path.join(www, 'app');

function pagesUnder(dir: string): string[] {
  return readdirSync(path.join(app, dir), { withFileTypes: true }).flatMap(
    (entry) =>
      entry.isDirectory()
        ? pagesUnder(path.join(dir, entry.name))
        : entry.name === 'page.md'
          ? [path.join(dir, entry.name)]
          : [],
  );
}

// What the markdoc loader generates for a docs page, as webpack would run it.
function generated(page: string): Promise<string> {
  const resourcePath = path.join(app, page);
  return new Promise((resolve, reject) => {
    const context = {
      resourcePath,
      getOptions: () => ({ dir: www, appDir: app }),
      getResolve: () => async (dir: string, request: string) =>
        require.resolve(path.resolve(dir, request)),
      addContextDependency() {},
      addDependency() {},
      async: () => (error: Error | null, source: string) =>
        error ? reject(error) : resolve(source),
    };
    markdocLoader.call(context, readFileSync(resourcePath, 'utf8'));
  });
}

test('every docs page keeps its frontmatter metadata and gets an og:image', async () => {
  const pages = pagesUnder('docs');
  expect(pages.length).toBeGreaterThan(0);
  for (const page of pages) {
    const source = docsOgMetadataLoader(await generated(page));
    expect(source, page).toContain('const frontmatterMetadata = {"title":');
    expect(source, page).toContain('...frontmatterMetadata,');
    expect(source, page).toContain('images: ["/api/docs-og?slug=');
    expect(source.match(/^export const metadata = /gm), page).toHaveLength(1);
  }
});

test('names the og:image by the page', async () => {
  const slugOf = async (page: string) =>
    docsOgMetadataLoader(await generated(page)).match(
      /images: \["\/api\/docs-og\?slug=([^"]+)"\]/,
    )?.[1];
  expect(await slugOf('docs/page.md')).toBe('index');
  expect(await slugOf('docs/instaql/page.md')).toBe('instaql');
  expect(await slugOf('docs/auth/google-oauth/[[...tab]]/page.md')).toBe(
    'auth/google-oauth',
  );
});

test('fails on a page without a metadata export', () => {
  expect(() =>
    docsOgMetadataLoader('const filepath = "/docs/new/page.md";\n'),
  ).toThrow('/docs/new/page.md: no metadata export');
});
