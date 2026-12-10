import { useEffect, useState } from "react";
import { changes } from "../../realtime/alerts";

export const ALERT_REFRESH_DEBOUNCE_MS = 800;

export function subscribeDebouncedAlertRefresh(
  onRefresh: () => void,
  debounceMs = ALERT_REFRESH_DEBOUNCE_MS,
  getVisibility: () => DocumentVisibilityState | undefined = () =>
    typeof document !== "undefined" ? document.visibilityState : "visible",
): () => void {
  let debounceTimer: ReturnType<typeof setTimeout> | null = null;
  const triggerImmediate = () => {
    if (getVisibility() === "visible") onRefresh();
  };
  const triggerDebounced = () => {
    if (getVisibility() !== "visible") return;
    if (debounceTimer !== null) clearTimeout(debounceTimer);
    debounceTimer = setTimeout(() => {
      debounceTimer = null;
      if (getVisibility() === "visible") onRefresh();
    }, debounceMs);
  };
  const timer = setInterval(triggerImmediate, 30000);
  changes.addEventListener("change", triggerDebounced);
  document.addEventListener("visibilitychange", triggerImmediate);
  return () => {
    if (debounceTimer !== null) clearTimeout(debounceTimer);
    clearInterval(timer);
    changes.removeEventListener("change", triggerDebounced);
    document.removeEventListener("visibilitychange", triggerImmediate);
  };
}

export function useAlertRefresh(): [number, () => void] {
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    return subscribeDebouncedAlertRefresh(() => setRevision((v) => v + 1));
  }, []);
  return [revision, () => setRevision((v) => v + 1)];
}
