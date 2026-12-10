// Plaid Link, the window where a customer picks their bank and signs in.
// It runs in Plaid's own frame, so the bank login never touches this app:
// what comes back is a one-time public token, which the ingestion service
// swaps for the long-lived access token and keeps encrypted.
//
// Plaid requires the script to be loaded from its CDN, not bundled. It's
// loaded on the first click rather than with the page.

const SCRIPT_URL = "https://cdn.plaid.com/link/v2/stable/link-initialize.js";

interface LinkHandler {
  open: () => void;
  destroy: () => void;
}

interface PlaidLinkError {
  error_code: string;
  display_message: string | null;
  error_message: string;
}

declare global {
  interface Window {
    Plaid?: {
      create: (config: {
        token: string;
        onSuccess: (publicToken: string) => void;
        onExit: (error: PlaidLinkError | null) => void;
      }) => LinkHandler;
    };
  }
}

let loading: Promise<void> | null = null;

function loadScript(): Promise<void> {
  if (window.Plaid) return Promise.resolve();
  loading ??= new Promise((resolve, reject) => {
    const script = document.createElement("script");
    script.src = SCRIPT_URL;
    script.async = true;
    script.onload = () => resolve();
    script.onerror = () => {
      loading = null; // let the next click try again
      reject(new Error("couldn't load Plaid Link from cdn.plaid.com"));
    };
    document.head.appendChild(script);
  });
  return loading;
}

// openLink shows Plaid Link for the given link token. It resolves with the
// public token once the customer finishes, or null if they close it.
export async function openLink(linkToken: string): Promise<string | null> {
  await loadScript();
  return new Promise((resolve, reject) => {
    const handler = window.Plaid!.create({
      token: linkToken,
      onSuccess: (publicToken) => {
        handler.destroy();
        resolve(publicToken);
      },
      onExit: (error) => {
        handler.destroy();
        if (error) reject(new Error(error.display_message ?? error.error_message));
        else resolve(null);
      },
    });
    handler.open();
  });
}
