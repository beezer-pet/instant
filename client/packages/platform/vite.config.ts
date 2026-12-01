import { defineConfig } from 'vite';
import { resolve } from 'path';

export default defineConfig({
  clearScreen: false,
  build: {
    target: ['es2020', 'edge88', 'firefox78', 'chrome87', 'safari14'],
    outDir: 'dist/standalone',
    lib: {
      formats: ['umd', 'es'],
      // this is the file that exports our components
      entry: resolve(__dirname, 'src', 'index.ts'),
      name: 'instant',
      fileName: 'index',
    },
    rolldownOptions: {
      output: {
        intro: '"use strict";',
      },
    },
  },
  define: {
    'process.env': {},
    // process.env is empty, so mutative runs its development checks
    'process.env.NODE_ENV': 'undefined',
  },
});
