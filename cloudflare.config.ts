import { bindings, defineConfig, exports } from "cf/config";

export default defineConfig({
  worker: {
    name: "nomi-practice6",
    compatibilityDate: "2026-11-30",
    entrypoint: "./src/cloudflare-worker.mjs",
    env: {
      NOMI_TAG: bindings.text("Nomi_Team01"),
      BUILD_ID: bindings.text("pr7"),
      ASSETS: bindings.assets(),
      NOMI_ROOM: bindings.durableObject({ worker: "nomi-practice6", exportName: "NomiRoom" }),
    },
    exports: {
      NomiRoom: exports.durableObject({ storage: "sqlite" }),
    },
    assets: { runWorkerFirst: true },
    "observability": {
      enabled: true,
      redactQueryString: true,
      logs: { enabled: true, invocationLogs: false },
      // Fetch spans include full URLs; the 2GIS API key is required in its query string.
      traces: { enabled: false },
    }
  }
});
