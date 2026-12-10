// Settings read at build time from the environment or a .env file (see
// .env.example). Both default to the services on this machine.
interface ImportMetaEnv {
  readonly VITE_API_URL?: string;
  readonly VITE_INGESTION_URL?: string;
}

interface ImportMeta {
  readonly env: ImportMetaEnv;
}
