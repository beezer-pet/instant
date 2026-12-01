import { defineConfig, esmExternalRequirePlugin } from 'vite';
import react from '@vitejs/plugin-react';
import { resolve } from 'path';

export default defineConfig({
  clearScreen: false,
  plugins: [
    react(),
    // don't bundle react libs
    // the user will have provided them already
    // via script tags or import maps.
    // The plugin also turns the bundled CommonJS require() calls of them
    // (react/jsx-runtime) into imports of the external.
    esmExternalRequirePlugin({ external: ['react', 'react-dom'] }),
  ],
  build: {
    target: ['es2020', 'edge88', 'firefox78', 'chrome87', 'safari14'],
    outDir: 'dist/standalone',
    lib: {
      formats: ['umd', 'es'],
      // this is the file that exports our components
      entry: resolve(__dirname, 'src', 'index.ts'),
      name: 'instantReact',
      fileName: 'index',
    },
    rolldownOptions: {
      output: {
        intro: '"use strict";',
        // Provide global variables to use in the UMD build
        // for externalized deps
        globals: {
          react: 'React',
          'react-dom': 'ReactDOM',
        },
      },
    },
  },
  define: {
    'process.env': {},
    // process.env is empty, so react/jsx-runtime uses its development build
    'process.env.NODE_ENV': 'undefined',
  },
});
