import { afterEach, expect, test, vi } from 'vitest';

afterEach(() => {
  vi.unstubAllEnvs();
  vi.resetModules();
});

test('a self-hosted dashboard reads the star count from its own server', async () => {
  vi.stubEnv('NEXT_PUBLIC_SELF_HOSTED', 'true');
  vi.stubEnv('INSTANT_API_URI', 'http://instant.test:8888');
  const { default: clientDB, prodDB } = await import(
    '../lib/intern/docs-feedback/db'
  );
  expect(prodDB).toBe(clientDB);
  expect(prodDB.core._reactor.config.apiURI).toBe('http://instant.test:8888');
});
