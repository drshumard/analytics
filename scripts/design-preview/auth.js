// Vite substitutes this local module for Supabase only in the design preview.
export function createClient() {
  const options = new URLSearchParams(window.location.search);
  const role = options.get("role") === "viewer" ? "viewer" : "admin";
  const user = {
    id: role === "viewer" ? "00000000-0000-4000-8000-000000000002" : "00000000-0000-4000-8000-000000000001",
    email: `${role}@example.test`,
  };
  const sample = { user, access_token: `local-design-preview-${role}` };
  let session = options.get("auth") === "signedout" ? null : sample;
  const listeners = new Set();

  function changeSession(next, event) {
    session = next;
    for (const listener of listeners) listener(event, session);
    return { data: { session }, error: null };
  }

  return {
    auth: {
      async getSession() { return { data: { session }, error: null }; },
      onAuthStateChange(listener) {
        listeners.add(listener);
        return { data: { subscription: { unsubscribe: () => listeners.delete(listener) } } };
      },
      async signInWithPassword() { return changeSession(sample, "SIGNED_IN"); },
      async signInWithOAuth() { return changeSession(sample, "SIGNED_IN"); },
      async signOut() { return changeSession(null, "SIGNED_OUT"); },
      async updateUser() { return { data: { user }, error: null }; },
      async resetPasswordForEmail() { return { data: {}, error: null }; },
    },
  };
}
