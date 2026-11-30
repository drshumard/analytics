// Vite substitutes this local module for Supabase only in the design preview.
export function createClient() {
  const options = new URLSearchParams(window.location.search);
  const role = options.get("role") === "viewer" ? "viewer" : "admin";
  const account = options.get("sampleAccount");
  const identity = /^[\w-]{1,80}$/.test(account || "") ? account + "-" + role : role;
  const defaultIds = {
    admin: "00000000-0000-4000-8000-000000000001",
    viewer: "00000000-0000-4000-8000-000000000002",
  };
  const user = {
    id: defaultIds[identity] ?? identity,
    email: `${role}@example.test`,
  };
  const sample = { user, access_token: `local-design-preview-${identity}` };
  let session = options.get("auth") === "signedout" ? null : sample;
  const listeners = new Set();

  function changeSession(next, event) {
    session = next;
    for (const listener of listeners) listener(event, session);
    return { data: { session }, error: null };
  }

  async function profile(metadata) {
    const current = session;
    if (!current) return { data: { user: null }, error: new Error("Sign in required.") };
    try {
      const response = await fetch("/api/design-preview/profile", {
        method: metadata ? "PUT" : "GET",
        headers: { authorization: "Bearer " + current.access_token, "content-type": "application/json" },
        body: metadata ? JSON.stringify(metadata) : undefined,
      });
      if (!response.ok) throw new Error("Profile unavailable.");
      const { user_metadata } = await response.json();
      const updatedUser = { ...current.user, user_metadata };
      if (metadata && session?.access_token === current.access_token) {
        changeSession({ ...current, user: updatedUser }, "USER_UPDATED");
      }
      return { data: { user: updatedUser }, error: null };
    } catch (error) {
      return { data: { user: null }, error };
    }
  }

  return {
    auth: {
      async getSession() { return { data: { session }, error: null }; },
      getUser() { return profile(); },
      onAuthStateChange(listener) {
        listeners.add(listener);
        return { data: { subscription: { unsubscribe: () => listeners.delete(listener) } } };
      },
      async signInWithPassword() { return changeSession(sample, "SIGNED_IN"); },
      async signInWithOAuth() { return changeSession(sample, "SIGNED_IN"); },
      async signOut() { return changeSession(null, "SIGNED_OUT"); },
      async updateUser(attributes) {
        if (attributes.data) return profile(attributes.data);
        return { data: { user }, error: null };
      },
      async resetPasswordForEmail() { return { data: {}, error: null }; },
    },
  };
}
