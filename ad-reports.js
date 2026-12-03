// Ad reports — which Facebook campaign / ad set / ad each registrant came from.
// Tables + SQL: db/migrate_ad_reports.sql. Main funnel only (needs visitor tracking).
//
//   syncAdCatalog(sb, acct)            every campaign/ad set/ad in the account → fb_ad_catalog
//   syncAdDaily(sb, acct, since, until) Meta spend per ad per day → fb_ad_daily
//   attributeRegistrations(sb, from, to) registrations in [from, to) → reg_attribution (SQL)

const FB_API_VERSION = () => process.env.FB_API_VERSION || 'v23.0';
const ALL_STATUSES = ['ACTIVE', 'PAUSED', 'DELETED', 'ARCHIVED', 'CAMPAIGN_PAUSED', 'ADSET_PAUSED',
    'DISAPPROVED', 'PENDING_REVIEW', 'WITH_ISSUES', 'IN_PROCESS', 'PREAPPROVED', 'PENDING_BILLING_INFO'];

// GET every page of a Graph edge.
async function graphAll(path, params) {
    const url = new URL(`https://graph.facebook.com/${FB_API_VERSION()}/${path}`);
    url.searchParams.set('access_token', process.env.FB_ACCESS_TOKEN);
    for (const [k, v] of Object.entries(params)) url.searchParams.set(k, typeof v === 'string' ? v : JSON.stringify(v));
    const rows = [];
    for (let next = url.toString(); next;) {
        const r = await fetch(next);
        const json = await r.json();
        if (!r.ok || json.error) throw new Error(json?.error?.message || `Graph HTTP ${r.status}`);
        rows.push(...(json.data || []));
        next = json.paging?.next || null;
    }
    return rows;
}

async function upsertChunks(sb, table, rows, onConflict) {
    for (let i = 0; i < rows.length; i += 500) {
        const { error } = await sb.from(table).upsert(rows.slice(i, i + 500), { onConflict });
        if (error) throw new Error(`${table} upsert: ${error.message}`);
    }
}

export async function syncAdCatalog(sb, acct) {
    const filtering = [{ field: 'effective_status', operator: 'IN', value: ALL_STATUSES }];
    const common = { limit: '500', filtering };
    const [campaigns, adsets, ads] = await Promise.all([
        graphAll(`${acct}/campaigns`, { ...common, fields: 'id,name,effective_status,created_time' }),
        graphAll(`${acct}/adsets`, { ...common, fields: 'id,name,campaign_id,effective_status,created_time' }),
        graphAll(`${acct}/ads`, { ...common, fields: 'id,name,campaign_id,adset_id,effective_status,created_time' }),
    ]);
    const now = new Date().toISOString();
    const row = (level) => (x) => ({
        id: x.id, level, name: x.name, campaign_id: x.campaign_id || null, adset_id: x.adset_id || null,
        ad_account_id: acct, status: x.effective_status || null, created_time: x.created_time || null, updated_at: now,
    });
    const rows = [...campaigns.map(row('campaign')), ...adsets.map(row('adset')), ...ads.map(row('ad'))];
    await upsertChunks(sb, 'fb_ad_catalog', rows, 'id');
    return { campaigns: campaigns.length, adsets: adsets.length, ads: ads.length };
}

// Meta spend per ad per day for [since, until] (inclusive, YYYY-MM-DD, account timezone).
export async function syncAdDaily(sb, acct, since, until) {
    const data = await graphAll(`${acct}/insights`, {
        level: 'ad', time_increment: '1', limit: '500',
        time_range: { since, until },
        fields: 'ad_id,adset_id,campaign_id,spend,inline_link_clicks,impressions',
    });
    const now = new Date().toISOString();
    const rows = data.map(x => ({
        date: x.date_start, ad_id: x.ad_id, adset_id: x.adset_id || null, campaign_id: x.campaign_id || null,
        ad_account_id: acct, spend: Number(x.spend) || 0, link_clicks: parseInt(x.inline_link_clicks) || 0,
        impressions: parseInt(x.impressions) || 0, updated_at: now,
    }));
    await upsertChunks(sb, 'fb_ad_daily', rows, 'date,ad_id');
    return rows.length;
}

export async function attributeRegistrations(sb, fromIso, toIso) {
    const { data, error } = await sb.rpc('attribute_registrations', { p_from: fromIso, p_to: toIso });
    if (error) throw new Error(`attribute_registrations: ${error.message}`);
    return data;
}

// Attribution rows for these (lowercased) emails, oldest first.
export async function attributionFor(sb, emails) {
    const out = [];
    for (let i = 0; i < emails.length; i += 2000) {
        const { data, error } = await sb.rpc('reg_attribution_for', { p_emails: emails.slice(i, i + 2000) });
        if (error) throw new Error(`reg_attribution_for: ${error.message}`);
        out.push(...(data || []));
    }
    return out;
}

// Paged read of a table filtered by a date range (PostgREST caps pages at 1000).
export async function readAll(query) {
    const rows = [];
    for (let page = 0; ; page++) {
        const { data, error } = await query().range(page * 1000, page * 1000 + 999);
        if (error) throw new Error(error.message);
        rows.push(...(data || []));
        if (!data || data.length < 1000) return rows;
    }
}
