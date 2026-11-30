export const AD_LINK_CLICKS = "Ad link clicks";
export const TRACKED_VISITORS = "Tracked registration-page visitors";

// Recognize labels supplied by earlier dashboards while preserving custom card names.
export function trafficMetricLabel(key, label) {
  if (key === "fb_link_clicks" && ["Reg. Page Visits", "Total Reg. Page Visited", "Registration page visits"].includes(label)) {
    return AD_LINK_CLICKS;
  }
  if (key === "reg_page_visits" && ["Page Views", "Registration-page visitors"].includes(label)) {
    return TRACKED_VISITORS;
  }
  return label;
}
