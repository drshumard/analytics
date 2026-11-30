import { useEffect, useState } from "react";

const endpoint = "/api/ab-test/comparison-defaults";

// Both reporting pages share the same workspace default. Keep a response tied
// to the authenticated workspace even if navigation changes during the request.
export default function useVariantDefaults({ funnel, userId, enabled, isAdmin, getHeaders, onSaved }) {
  const scope = JSON.stringify([userId, funnel]);
  const [record, setRecord] = useState(null);
  const [attempt, setAttempt] = useState(0);

  useEffect(() => {
    if (!enabled || !userId) return;
    const controller = new AbortController();
    setRecord(null);
    async function load() {
      try {
        const headers = await getHeaders(funnel, userId);
        const response = await fetch(endpoint, { headers, signal: controller.signal });
        if (!response.ok) throw new Error();
        const value = await response.json();
        if (!controller.signal.aborted) setRecord({ scope, value });
      } catch {
        if (!controller.signal.aborted) setRecord({ scope, error: "Couldn’t load workspace defaults." });
      }
    }
    load();
    return () => controller.abort();
  }, [scope, funnel, userId, enabled, getHeaders, attempt]);

  async function save(selection) {
    const headers = await getHeaders(funnel, userId);
    const response = await fetch(endpoint, { method: "PUT", headers, body: JSON.stringify(selection) });
    if (!response.ok) throw new Error("Couldn’t save workspace defaults. Try again.");
    const value = await response.json();
    setRecord(current => current?.scope === scope ? { scope, value } : current);
    onSaved();
  }

  const current = record?.scope === scope ? record : null;
  return {
    value: current?.value,
    loading: enabled && !!userId && !current,
    error: current?.error,
    retry: () => setAttempt(n => n + 1),
    save: isAdmin ? save : null,
  };
}
