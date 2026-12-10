import { useState } from "react";

// useReload gives a page a number to put in its effect's dependencies, and a
// function that bumps it now and again shortly after. A newly linked account
// shows at once; its transactions take a few seconds to sync, score and show.
export function useReload(): [number, () => void] {
  const [version, setVersion] = useState(0);
  const reload = () => {
    setVersion((v) => v + 1);
    setTimeout(() => setVersion((v) => v + 1), 10_000);
  };
  return [version, reload];
}
