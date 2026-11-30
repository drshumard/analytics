const events = [
  ["registrations", "Registrations"], ["attended", "Attended"], ["replays", "Replays"],
  ["viewedcta", "Viewed CTA"], ["clickedcta", "Clicked CTA"],
].map(([column_name, display_label]) => ({ column_name, display_label }));
const sources = [
  ["purchases_fb", "Paid ads"], ["purchases_native", "Native ads"], ["purchases_retargeting", "Retargeting"],
].map(([column_name, label]) => ({ column_name, source_label: label, display_label: label }));

const funnels = [
  { key: "analytics", label: "Main funnel", brand: "Shumard", has_fb: true, split_test: true, webinar_milestones: true, events, sources },
  { key: "community", label: "Community referrals", brand: "Community", has_fb: false, split_test: false, webinar_milestones: false,
    events: [{ column_name: "enrolled", display_label: "Referrals enrolled" }], sources },
];

const calendar = new Intl.DateTimeFormat("en-US", { timeZone: "America/Los_Angeles", year: "numeric", month: "2-digit", day: "2-digit" });
const weekday = new Intl.DateTimeFormat("en-US", { timeZone: "America/Los_Angeles", weekday: "long" });
const [month, day, year] = calendar.format(new Date()).split("/").map(Number);
const today = Date.UTC(year, month - 1, day, 12);
const arms = ["A", "B", "C", "undetected"];
const trafficShares = [.49, .24, .21, .06];
const signupShares = [.46, .28, .21, .05];
const attendeeShares = [.43, .31, .21, .05];
const buyerShares = [.40, .34, .22, .04];

// Allocate whole events across arms, preserving each daily total after rounding.
function distribute(count, shares) {
  const exact = shares.map(share => count * share);
  const counts = exact.map(Math.floor);
  const remainder = count - counts.reduce((sum, value) => sum + value, 0);
  const order = shares.map((_, i) => i).sort((a, b) => (exact[b] - counts[b]) - (exact[a] - counts[a]));
  for (const i of order.slice(0, remainder)) counts[i]++;
  return counts;
}

const days = Array.from({ length: 65 }, (_, index) => {
  const date = new Date(today - index * 86_400_000);
  const registrations = Math.round(126 + (64 - index) * 1.3 + 29 * Math.sin(index * 2.1) + 33 * Math.cos(index * 0.8));
  const portion = share => Math.round(registrations * share);
  const purchases = portion(0.053);
  const paid = Math.floor(purchases * 0.7);
  const native = Math.floor(purchases * 0.15);
  const metrics = {
    fb_spend: Math.round((1.7 * registrations + 23 * Math.sin(index)) * 100) / 100,
    fb_link_clicks: portion(3.1), reg_page_visits: portion(2.7), registrations,
    attended: portion(0.52), replays: portion(0.34), viewedcta: portion(0.21), clickedcta: portion(0.13),
    stayed_45: portion(0.41), stayed_60: portion(0.29), stayed_80: portion(0.23), enrolled: portion(0.19),
    purchases, total_purchases: purchases, purchases_fb: paid, purchases_native: native, purchases_retargeting: purchases - paid - native,
  };
  const variants = Object.fromEntries(arms.map(arm => [arm, {}]));
  for (const [key, count] of Object.entries(metrics)) {
    if (key === "purchases" || key === "total_purchases") continue;
    if (key === "fb_spend" || key === "fb_link_clicks") {
      // Only A and C have dedicated campaign reporting in the last four days.
      arms.forEach((arm, i) => {
        const measured = index < 4 && (arm === "A" || arm === "C");
        const scale = key === "fb_spend" ? 100 : 1;
        variants[arm][key] = measured ? Math.round(count * trafficShares[i] * scale) / scale : null;
      });
      continue;
    }
    let shares = attendeeShares;
    if (key.startsWith("purchases_")) shares = buyerShares;
    if (key === "registrations" || key === "enrolled") shares = signupShares;
    if (key === "reg_page_visits") shares = trafficShares;
    const values = distribute(count, shares);
    arms.forEach((arm, i) => { variants[arm][key] = values[i]; });
  }
  for (const bucket of Object.values(variants)) {
    bucket.total_purchases = bucket.purchases_fb + bucket.purchases_native + bucket.purchases_retargeting;
    bucket.purchases = bucket.total_purchases;
  }
  return { date: calendar.format(date), day: weekday.format(date), ...metrics, variants };
});

const lenses = [
  { id: "default-all", name: "All metrics", metrics: Object.keys(days[0]).filter(key => !["day", "date", "variants"].includes(key)) },
  { id: "registration", name: "Acquisition", metrics: ["fb_spend", "registrations", "attended", "total_purchases", "enrolled"] },
];
const people = ["Jordan Chen", "Maya Walker", "Robin Morgan", "Avery Taylor", "Sam Patel", "Ellis Park", "Casey Lewis", "Riley Hunt"].map((name, index) => ({
  name, contact_id: `person-${index}`, email: name.toLowerCase().replace(" ", ".") + "@example.test",
  stage: ["registration", "attended", "purchase", "replay"][index % 4],
  is_tracked: true, visit_count: index + 1, attribution: { utm_source: ["meta", "newsletter"][index % 2] },
  last_activity: new Date(Date.now() - (index + 1) * 3_600_000).toISOString(),
}));
const activity = people.map((person, index) => ({
  id: person.contact_id, event_type: ["registrations", "attended", "purchases", "replays"][index % 4],
  name: person.name, email: person.email, event_time: person.last_activity, metadata: { variant: ["A", "B", "C"][index % 3] },
}));
const referrals = [
  { id: "referral", name: "Community member", email: "member@example.test", event_type: "enrolled" },
  { id: "buyer", name: "Community buyer", email: "buyer@example.test", event_type: "purchases" },
].map(event => ({ ...event, event_time: new Date().toISOString() }));
const emailSources = [
  { source: "Welcome series", clicks: 104, people: 79, buyers: 9, conversion: 11.4 },
  { source: "Workshop invitation", clicks: 61, people: 42, buyers: 3, conversion: 7.1 },
];
const preferences = new Map();
const comparisonDefaults = new Map();
const accountMetadata = new Map();

function paginate(items, params) {
  const offset = Math.max(0, Number(params.get("offset") || 0));
  const limit = Math.max(0, Number(params.get("limit") || 100));
  return items.slice(offset, offset + limit);
}

export async function previewApi(request, response, next) {
  if (!request.url.startsWith("/api/")) return next();
  const { pathname, searchParams } = new URL(request.url, "http://127.0.0.1");
  const workspace = request.headers["x-funnel"] || "analytics";
  const funnel = funnels.find(item => item.key === workspace);
  const role = request.headers.authorization?.endsWith("-viewer") ? "viewer" : "admin";
  // Each synthetic bearer represents one preview account, even when two accounts share a role.
  const preferenceKey = (request.headers.authorization || "signed-out") + "/" + workspace;
  function json(data, status = 200) {
    response.writeHead(status, { "Content-Type": "application/json", "Cache-Control": "no-store", "X-Design-Preview": "synthetic" });
    response.end(JSON.stringify(data));
  }

  if (pathname === "/api/design-preview/profile") {
    const token = request.headers.authorization || "";
    if (!/^Bearer local-design-preview-[\w-]+$/.test(token)) return json({ error: "Sign in required." }, 401);
    const returning = process.env.DESIGN_PREVIEW_RETURNING_USERS === "true" &&
      /^Bearer local-design-preview-(viewer|admin)$/.test(token);
    const metadata = accountMetadata.get(token) ?? (returning ? { whats_new_v4: true } : {});
    if (request.method === "GET") return json({ user_metadata: metadata });
    if (request.method !== "PUT") return json({ error: "Unsupported method." }, 405);
    let raw = "";
    for await (const chunk of request) raw += chunk;
    try {
      const patch = JSON.parse(raw);
      if (!patch || typeof patch !== "object" || Array.isArray(patch)) return json({ error: "Invalid metadata." }, 400);
      const updated = { ...metadata, ...patch };
      accountMetadata.set(token, updated);
      return json({ user_metadata: updated });
    } catch {
      return json({ error: "Invalid metadata." }, 400);
    }
  }
  if (pathname === "/api/ab-test/comparison-defaults") {
    if (!request.headers.authorization?.startsWith("Bearer local-design-preview-")) return json({ error: "Sign in required." }, 401);
    if (!funnel) return json({ error: "Unknown preview workspace." }, 404);
    if (request.method === "GET") return json(comparisonDefaults.get(workspace) ?? { variants: ["A", "B"], baseline: "A" });
    if (request.method !== "PUT") return json({ error: "Unsupported method." }, 405);
    if (role !== "admin") return json({ error: "Admin access required." }, 403);
    let raw = "";
    for await (const chunk of request) raw += chunk;
    try {
      const { variants, baseline } = JSON.parse(raw);
      if (!Array.isArray(variants) || !variants.length || !variants.every(id => arms.includes(id)) ||
          new Set(variants).size !== variants.length || !variants.includes(baseline)) {
        return json({ error: "Invalid variant selection or baseline." }, 400);
      }
      const value = { variants, baseline };
      comparisonDefaults.set(workspace, value);
      return json(value);
    } catch {
      return json({ error: "Invalid variant selection." }, 400);
    }
  }
  if (request.method === "PUT" && pathname === "/api/me/preferences") {
    let raw = "";
    for await (const chunk of request) raw += chunk;
    try {
      const updated = { ...preferences.get(preferenceKey), ...JSON.parse(raw).preferences };
      preferences.set(preferenceKey, updated);
      return json({ preferences: updated });
    } catch {
      return json({ error: "Invalid preference data." }, 400);
    }
  }
  if (request.method !== "GET") return json({ error: "This operation requires a connected backend." }, 405);
  if (!funnel) return json({ error: "Unknown preview workspace." }, 404);
  if (workspace === "community" && pathname.startsWith("/api/crm/")) {
    return json({ error: "This sample workspace has no tracking tables." }, 503);
  }

  switch (pathname) {
    case "/api/me":
      return json({ role, preferences: preferences.get(preferenceKey) || {} });
    case "/api/me/funnels":
      return json({ funnels: funnels.map(item => item.key), meta: funnels });
    case "/api/metrics":
      return json({ data: paginate(days, searchParams) });
    case "/api/custom-metrics":
      return json({ data: [{ id: "attendance-rate", name: "Attendance rate", formula: "attended / registrations * 100", format: "percent" }] });
    case "/api/lenses":
      return json({ data: lenses });
    case "/api/ab-test/start":
      return json({ start: null });
    case "/api/activity": {
      const source = workspace === "community" ? referrals : activity;
      const type = searchParams.get("type");
      return json({ data: paginate(source.filter(item => !type || item.event_type === type), searchParams) });
    }
    case "/api/crm/contacts": {
      const search = (searchParams.get("search") || "").toLowerCase();
      const stage = searchParams.get("stage");
      const matches = people.filter(person => (!stage || person.stage === stage) &&
        (person.email.includes(search) || person.name.toLowerCase().includes(search)));
      return json({ data: paginate(matches, searchParams), total: matches.length });
    }
    case "/api/crm/stats":
      return json({ total: 8, registrations: 8, attended: 4, replays: 2, viewedcta: 3, clickedcta: 2, purchases: 2 });
    case "/api/crm/email-report":
      return json({ totals: { clicks: 165, people: 121, buyers: 12, conversion: 9.9, window_days: 30 }, sources: emailSources });
    case "/api/crm/email-report/clicks":
      return json({ source: searchParams.get("source"), clicks: [] });
    case "/api/insights/conversations":
      return json({ data: [] });
    case "/api/sales-pages":
    case "/api/reg-page-variants":
      return json({ map: {}, default: {}, isDefault: true });
    case "/api/admin/funnel":
      return json({ funnel, sources: funnel.sources, events: funnel.events });
    case "/api/admin/funnel-users":
      return json({ users: [] });
    default:
      if (pathname.startsWith("/api/crm/contacts/")) {
        const id = decodeURIComponent(pathname.split("/").pop());
        const contact = people.find(person => person.contact_id === id || person.email === id);
        return contact ? json({ contact, timeline: [], events: [], visits: [], linked: [] }) : json({ error: "Person not found." }, 404);
      }
      return json({ error: "Unavailable in the design preview." }, 404);
  }
}
