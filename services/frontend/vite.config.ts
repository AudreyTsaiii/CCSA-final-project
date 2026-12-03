import { defineConfig } from 'vite';

// `npm run dev` proxies /ws to the mock server (tools/mock-ws, port 8090) or to whatever
// WS_TARGET points at, e.g. the Compose game server: WS_TARGET=ws://127.0.0.1:8081.
const target = process.env.WS_TARGET ?? 'ws://127.0.0.1:8090';

export default defineConfig({
  server: {
    host: '127.0.0.1',
    port: 5173,
    proxy: { '/ws': { target, ws: true } },
  },
  preview: { host: '127.0.0.1', port: 4173 },
  build: { outDir: 'dist', sourcemap: true },
});
