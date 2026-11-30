import { useState } from "react";

const mono = "'Geist Mono',ui-monospace,monospace";
const CHART_COLORS = [
  "#2a78d6",
  "#eb6834",
  "#1baf7a",
  "#eda100",
  "#e87ba4",
  "#008300",
  "#4a3aa7",
  "#e34948",
];
const VIZ = {
  grid: "var(--ds-border)",
  axis: "var(--ds-gray-400)",
  muted: "var(--ds-gray-600)",
  ink: "var(--ds-gray-900)",
  sub: "var(--ds-gray-700)",
  surface: "var(--ds-background-100)",
  good: "var(--ds-green-600)",
  bad: "var(--ds-red-600)",
};

function niceCeil(n) {
  if (n <= 0) return 1;
  const exp = Math.pow(10, Math.floor(Math.log10(n)));
  const norm = n / exp;
  let nice;
  if (norm <= 1) nice = 1;
  else if (norm <= 2) nice = 2;
  else if (norm <= 5) nice = 5;
  else nice = 10;
  return nice * exp;
}
function fmtChartNum(v) {
  if (!Number.isFinite(v)) return "";
  const abs = Math.abs(v);
  if (abs >= 1e6) return (v / 1e6).toFixed(abs >= 1e7 ? 0 : 1) + "M";
  if (abs >= 1e3) return (v / 1e3).toFixed(abs >= 1e4 ? 0 : 1) + "k";
  if (Number.isInteger(v)) return String(v);
  if (abs >= 10) return v.toFixed(0);
  if (abs >= 1) return v.toFixed(1);
  if (abs > 0) return v.toFixed(2);
  return "0";
}

const fmtTipNum = (v) =>
  Number.isFinite(v)
    ? v.toLocaleString(undefined, { maximumFractionDigits: 2 })
    : "—";

// One fixed-position tooltip shared by all marks of a chart.
function useVizTip() {
  const [tip, setTip] = useState(null); // { x, y, title, lines:[{swatch,text}] }
  const show = (e, title, lines) =>
    setTip({ x: e.clientX, y: e.clientY, title, lines });
  const move = (e) =>
    setTip((t) => (t ? { ...t, x: e.clientX, y: e.clientY } : t));
  const hide = () => setTip(null);
  const node = tip ? (
    <div
      style={{
        position: "fixed",
        left: Math.min(
          tip.x + 12,
          (typeof window !== "undefined" ? window.innerWidth : 1000) - 250,
        ),
        top: tip.y + 14,
        zIndex: 1000,
        background: "var(--ds-gray-900)",
        color: "#fff",
        borderRadius: 8,
        padding: "8px 11px",
        fontSize: 12,
        lineHeight: 1.55,
        pointerEvents: "none",
        boxShadow: "var(--ds-shadow-menu)",
        maxWidth: 240,
      }}
    >
      {tip.title && <div style={{ fontWeight: 600 }}>{tip.title}</div>}
      {(tip.lines || []).map((l, i) => (
        <div key={i} style={{ display: "flex", alignItems: "center", gap: 6 }}>
          {l.swatch && (
            <span
              style={{
                width: 8,
                height: 8,
                borderRadius: 2,
                background: l.swatch,
                display: "inline-block",
                flexShrink: 0,
              }}
            />
          )}
          <span>{l.text}</span>
        </div>
      ))}
    </div>
  ) : null;
  return { show, move, hide, node };
}

const CHART_WRAP = {
  margin: "12px 0",
  padding: 16,
  border: "1px solid var(--ds-border)",
  borderRadius: 8,
  background: "var(--ds-background-100)",
};
const CHART_TITLE = {
  fontSize: 13,
  fontWeight: 600,
  color: VIZ.ink,
  marginBottom: 8,
};
const CHART_LEGEND = {
  display: "flex",
  flexWrap: "wrap",
  gap: 14,
  marginTop: 8,
  justifyContent: "center",
};
const CHART_LEGEND_ITEM = {
  display: "inline-flex",
  alignItems: "center",
  gap: 6,
  fontSize: 12,
  color: VIZ.sub,
};

// Rounded data-end, square baseline (4px cap; plain rect when too small).
function barPath(x, y, w, h, up) {
  const r = Math.min(4, w / 2, h);
  if (h <= 0 || r <= 0) return `M${x},${y} h${w} v${h} h${-w} Z`;
  if (up)
    return `M${x},${y + h} v${-(h - r)} q0,${-r} ${r},${-r} h${w - 2 * r} q${r},0 ${r},${r} v${h - r} Z`;
  return `M${x},${y} v${h - r} q0,${r} ${r},${r} h${w - 2 * r} q${r},0 ${r},${-r} v${-(h - r)} Z`;
}

// Part-to-whole donut: slices in fixed categorical order (sorted by size,
// tail folded into "Other"), 2px surface gaps, total in the center, legend
// carries label + value + share (identity is never color-alone).
function DonutChart({ spec, tip }) {
  let rows = (spec.data || [])
    .map((d) => ({
      label: String(d.label ?? d[spec.x] ?? "?"),
      value: Number(d.value ?? d.y),
    }))
    .filter((r) => Number.isFinite(r.value) && r.value > 0);
  if (!rows.length)
    return (
      <div style={{ padding: 12, color: VIZ.muted, fontSize: 13 }}>
        (empty chart)
      </div>
    );
  rows.sort((a, b) => b.value - a.value);
  if (rows.length > 6) {
    const rest = rows.slice(5).reduce((s, r) => s + r.value, 0);
    rows = [...rows.slice(0, 5), { label: "Other", value: rest }];
  }
  const total = rows.reduce((s, r) => s + r.value, 0);
  const H = 210,
    cx = 105,
    cy = 105,
    R = 88,
    ir = 56;
  let a = -Math.PI / 2;
  const slices = rows.map((r, i) => {
    const a0 = a;
    a += (r.value / total) * 2 * Math.PI;
    return {
      ...r,
      a0,
      a1: a,
      pct: Math.round((r.value / total) * 1000) / 10,
      color: CHART_COLORS[i % 8],
    };
  });
  const pt = (ang, rad) => [cx + rad * Math.cos(ang), cy + rad * Math.sin(ang)];
  const arc = (s) => {
    if (s.a1 - s.a0 >= 2 * Math.PI - 0.001) return null; // single full slice → ring
    const large = s.a1 - s.a0 > Math.PI ? 1 : 0;
    const [x0, y0] = pt(s.a0, R),
      [x1, y1] = pt(s.a1, R),
      [x2, y2] = pt(s.a1, ir),
      [x3, y3] = pt(s.a0, ir);
    return `M${x0},${y0} A${R},${R} 0 ${large} 1 ${x1},${y1} L${x2},${y2} A${ir},${ir} 0 ${large} 0 ${x3},${y3} Z`;
  };
  return (
    <div
      style={{
        display: "flex",
        alignItems: "center",
        gap: 20,
        flexWrap: "wrap",
      }}
    >
      <svg
        viewBox={`0 0 210 ${H}`}
        style={{ width: 190, maxWidth: "45%", height: "auto", flexShrink: 0 }}
      >
        {slices.map((s, i) => {
          const d = arc(s);
          const handlers = {
            onMouseEnter: (e) =>
              tip.show(e, s.label, [
                { swatch: s.color, text: `${fmtTipNum(s.value)} · ${s.pct}%` },
              ]),
            onMouseMove: tip.move,
            onMouseLeave: tip.hide,
          };
          if (!d)
            return (
              <circle
                key={i}
                cx={cx}
                cy={cy}
                r={(R + ir) / 2}
                fill="none"
                stroke={s.color}
                strokeWidth={R - ir}
                {...handlers}
              />
            );
          return (
            <path
              key={i}
              d={d}
              fill={s.color}
              stroke={VIZ.surface}
              strokeWidth={2}
              {...handlers}
            />
          );
        })}
        <text
          x={cx}
          y={cy - 2}
          textAnchor="middle"
          fontSize={22}
          fontWeight={600}
          fill={VIZ.ink}
        >
          {fmtChartNum(total)}
        </text>
        <text
          x={cx}
          y={cy + 16}
          textAnchor="middle"
          fontSize={11}
          fill={VIZ.muted}
        >
          {spec.center_label || "total"}
        </text>
      </svg>
      <div
        style={{
          display: "flex",
          flexDirection: "column",
          gap: 6,
          minWidth: 150,
          flex: 1,
        }}
      >
        {slices.map((s, i) => (
          <div
            key={i}
            style={{
              display: "flex",
              alignItems: "center",
              gap: 8,
              fontSize: 13,
            }}
          >
            <span
              style={{
                width: 10,
                height: 10,
                borderRadius: 3,
                background: s.color,
                flexShrink: 0,
              }}
            />
            <span
              style={{
                color: VIZ.sub,
                flex: 1,
                overflow: "hidden",
                textOverflow: "ellipsis",
                whiteSpace: "nowrap",
              }}
            >
              {s.label}
            </span>
            <span
              style={{
                color: VIZ.ink,
                fontWeight: 600,
                fontVariantNumeric: "tabular-nums",
              }}
            >
              {fmtTipNum(s.value)}
            </span>
            <span
              style={{
                color: VIZ.muted,
                fontVariantNumeric: "tabular-nums",
                minWidth: 44,
                textAlign: "right",
              }}
            >
              {s.pct}%
            </span>
          </div>
        ))}
      </div>
    </div>
  );
}

// Ranked categories (top states, campaigns by spend): horizontal bars, ONE hue
// (magnitude is the job), value in ink at each bar end, labels never clipped.
function HBarChart({ spec, tip }) {
  const xKey = spec.x || "label";
  const sKey = (spec.series && spec.series[0] && spec.series[0].key) || "value";
  const rows = (spec.data || [])
    .map((d) => ({
      label: String(d[xKey] ?? d.label ?? "?"),
      value: Number(d[sKey] ?? d.value),
    }))
    .filter((r) => Number.isFinite(r.value))
    .slice(0, 20);
  if (!rows.length)
    return (
      <div style={{ padding: 12, color: VIZ.muted, fontSize: 13 }}>
        (empty chart)
      </div>
    );
  const max = Math.max(...rows.map((r) => r.value), 0) || 1;
  const W = 640,
    rowH = 30,
    barH = 18,
    LAB = 132,
    VAL = 64;
  const H = rows.length * rowH + 4;
  const innerW = W - LAB - VAL - 16;
  const color =
    (spec.series && spec.series[0] && spec.series[0].color) || CHART_COLORS[0];
  return (
    <svg
      viewBox={`0 0 ${W} ${H}`}
      style={{ width: "100%", height: "auto", display: "block" }}
    >
      {rows.map((r, i) => {
        const y = i * rowH + 2;
        const w = Math.max((r.value / max) * innerW, 1.5);
        const handlers = {
          onMouseEnter: (e) =>
            tip.show(e, r.label, [{ swatch: color, text: fmtTipNum(r.value) }]),
          onMouseMove: tip.move,
          onMouseLeave: tip.hide,
        };
        return (
          <g key={i}>
            <text
              x={LAB - 8}
              y={y + barH / 2 + 4}
              textAnchor="end"
              fontSize={12}
              fill={VIZ.sub}
            >
              {r.label.length > 18 ? r.label.slice(0, 17) + "…" : r.label}
            </text>
            <path
              d={`M${LAB},${y} h${w - Math.min(4, w / 2)} q${Math.min(4, w / 2)},0 ${Math.min(4, w / 2)},${Math.min(4, barH / 2)} v${barH - 2 * Math.min(4, barH / 2)} q0,${Math.min(4, barH / 2)} ${-Math.min(4, w / 2)},${Math.min(4, barH / 2)} h${-(w - Math.min(4, w / 2))} Z`}
              fill={color}
              {...handlers}
            />
            <text
              x={LAB + w + 8}
              y={y + barH / 2 + 4}
              fontSize={12}
              fontWeight={600}
              fill={VIZ.ink}
              fontVariantNumeric="tabular-nums"
            >
              {fmtChartNum(r.value)}
            </text>
          </g>
        );
      })}
    </svg>
  );
}

// XY chart (line / area / bar over an ordered x). Single series wears one hue
// and needs no legend; grouped series follow the fixed categorical order.
function XYChart({ spec, tip }) {
  const type =
    spec.type === "bar" ? "bar" : spec.type === "area" ? "area" : "line";
  const xKey = spec.x || "x";
  const series = (Array.isArray(spec.series) ? spec.series : [])
    .filter((s) => s && s.key)
    .slice(0, 8);
  if (series.length === 0)
    return (
      <div style={{ padding: 12, color: VIZ.muted, fontSize: 13 }}>
        (chart has no series)
      </div>
    );
  const colorFor = (s, si) => s.color || CHART_COLORS[si % 8];

  const W = 640,
    H = 280,
    PAD_L = 48,
    PAD_R = 16,
    PAD_T = 12,
    PAD_B = 44;
  const innerW = W - PAD_L - PAD_R;
  const innerH = H - PAD_T - PAD_B;

  let yMin = 0,
    yMax = 0;
  spec.data.forEach((d) =>
    series.forEach((s) => {
      const v = Number(d[s.key]);
      if (Number.isFinite(v)) {
        if (v < yMin) yMin = v;
        if (v > yMax) yMax = v;
      }
    }),
  );
  if (yMax === yMin) yMax = yMin + 1;
  const niceMax = niceCeil(yMax * 1.1);
  const niceMin = yMin >= 0 ? 0 : -niceCeil(-yMin * 1.1);
  const range = niceMax - niceMin || 1;
  const clipId = `chartclip-${Math.random().toString(36).slice(2, 9)}`;

  const yScale = (v) => PAD_T + innerH - ((v - niceMin) / range) * innerH;
  const xCount = spec.data.length;
  const xScale = (i) =>
    PAD_L + (xCount === 1 ? innerW / 2 : (i / (xCount - 1)) * innerW);
  const groupW = innerW / Math.max(xCount, 1);
  const barW =
    type === "bar"
      ? Math.min(24, Math.max(2, (groupW * 0.8) / series.length))
      : 0;

  const yTicks = [];
  for (let t = 0; t <= 5; t++) {
    const v = niceMin + range * (t / 5);
    yTicks.push({ v, y: yScale(v) });
  }
  const xLabelEvery = Math.max(1, Math.ceil(xCount / 8));
  const zeroY = yScale(0);
  const colW = innerW / Math.max(xCount, 1);

  const tipForIndex = (e, i) => {
    const d = spec.data[i];
    tip.show(
      e,
      String(d[xKey] ?? ""),
      series.map((s, si) => ({
        swatch: colorFor(s, si),
        text: `${s.label || s.key}: ${fmtTipNum(Number(d[s.key]))}`,
      })),
    );
  };
  const showBarLabels = type === "bar" && series.length === 1 && xCount <= 8;

  return (
    <>
      <svg
        viewBox={`0 0 ${W} ${H}`}
        style={{ width: "100%", height: "auto", display: "block" }}
      >
        <defs>
          <clipPath id={clipId}>
            <rect x={PAD_L} y={PAD_T - 6} width={innerW} height={innerH + 6} />
          </clipPath>
        </defs>
        {yTicks.map((t, i) => (
          <g key={`t${i}`}>
            <line
              x1={PAD_L}
              y1={t.y}
              x2={W - PAD_R}
              y2={t.y}
              stroke={VIZ.grid}
              strokeWidth={1}
            />
            <text
              x={PAD_L - 6}
              y={t.y + 3}
              fontSize={10}
              fill={VIZ.muted}
              textAnchor="end"
            >
              {fmtChartNum(t.v)}
            </text>
          </g>
        ))}
        <line
          x1={PAD_L}
          y1={H - PAD_B}
          x2={W - PAD_R}
          y2={H - PAD_B}
          stroke={VIZ.axis}
        />
        {spec.data.map(
          (d, i) =>
            (i % xLabelEvery === 0 || i === xCount - 1) && (
              <text
                key={`x${i}`}
                x={xScale(i)}
                y={H - PAD_B + 14}
                fontSize={10}
                fill={VIZ.muted}
                textAnchor="middle"
              >
                {(() => {
                  const s = String(d[xKey] ?? "");
                  return s.length > 10 ? s.slice(0, 10) : s;
                })()}
              </text>
            ),
        )}
        <g clipPath={`url(#${clipId})`}>
          {series.map((s, si) => {
            const color = colorFor(s, si);
            if (type === "bar") {
              return spec.data.map((d, i) => {
                const v = Number(d[s.key]);
                if (!Number.isFinite(v)) return null;
                const x = xScale(i) - (barW * series.length) / 2 + si * barW;
                const y = yScale(v);
                const h = Math.max(Math.abs(zeroY - y), 1);
                return (
                  <path
                    key={`${si}-${i}`}
                    d={barPath(x, Math.min(y, zeroY), barW * 0.86, h, v >= 0)}
                    fill={color}
                    onMouseEnter={(e) => tipForIndex(e, i)}
                    onMouseMove={tip.move}
                    onMouseLeave={tip.hide}
                  />
                );
              });
            }
            const pts = spec.data
              .map((d, i) => {
                const v = Number(d[s.key]);
                return Number.isFinite(v)
                  ? { x: xScale(i), y: yScale(v), i }
                  : null;
              })
              .filter(Boolean);
            if (pts.length === 0) return null;
            const polyPts = pts.map((p) => `${p.x},${p.y}`).join(" ");
            return (
              <g key={`s${si}`}>
                {type === "area" && pts.length >= 2 && (
                  <path
                    d={`M${pts[0].x},${zeroY} L${pts.map((p) => `${p.x},${p.y}`).join(" L")} L${pts[pts.length - 1].x},${zeroY} Z`}
                    fill={color}
                    opacity={0.1}
                  />
                )}
                <polyline
                  points={polyPts}
                  fill="none"
                  stroke={color}
                  strokeWidth={2}
                  strokeLinejoin="round"
                  strokeLinecap="round"
                />
                {pts.length <= 60 &&
                  pts.map((p, i) => (
                    <circle
                      key={i}
                      cx={p.x}
                      cy={p.y}
                      r={4}
                      fill={color}
                      stroke={VIZ.surface}
                      strokeWidth={2}
                    />
                  ))}
              </g>
            );
          })}
        </g>
        {showBarLabels &&
          spec.data.map((d, i) => {
            const v = Number(d[series[0].key]);
            if (!Number.isFinite(v)) return null;
            return (
              <text
                key={`bl${i}`}
                x={xScale(i)}
                y={yScale(v) - 6}
                fontSize={11}
                fontWeight={600}
                fill={VIZ.sub}
                textAnchor="middle"
              >
                {fmtChartNum(v)}
              </text>
            );
          })}
        {/* full-height hover columns: one tooltip per x showing every series */}
        {spec.data.map((d, i) => (
          <rect
            key={`hov${i}`}
            x={xScale(i) - colW / 2}
            y={PAD_T}
            width={colW}
            height={innerH}
            fill="transparent"
            onMouseEnter={(e) => tipForIndex(e, i)}
            onMouseMove={tip.move}
            onMouseLeave={tip.hide}
          />
        ))}
      </svg>
      {series.length > 1 && (
        <div style={CHART_LEGEND}>
          {series.map((s, si) => (
            <span key={si} style={CHART_LEGEND_ITEM}>
              <span
                style={{
                  width: 10,
                  height: 10,
                  borderRadius: 2,
                  background: colorFor(s, si),
                  display: "inline-block",
                }}
              />
              <span>{s.label || s.key}</span>
            </span>
          ))}
        </div>
      )}
    </>
  );
}

function MdChart({ spec }) {
  const tip = useVizTip();
  if (!spec || !Array.isArray(spec.data) || spec.data.length === 0) {
    return (
      <div style={{ padding: 12, color: VIZ.muted, fontSize: 13 }}>
        (empty chart)
      </div>
    );
  }
  const body =
    spec.type === "donut" || spec.type === "pie" ? (
      <DonutChart spec={spec} tip={tip} />
    ) : spec.type === "hbar" ? (
      <HBarChart spec={spec} tip={tip} />
    ) : (
      <XYChart spec={spec} tip={tip} />
    );
  return (
    <div style={CHART_WRAP}>
      {spec.title && <div style={CHART_TITLE}>{spec.title}</div>}
      {body}
      {tip.node}
    </div>
  );
}

// KPI row of stat tiles: label · value · optional delta (signed; green when
// good) · optional note. The block form for headline numbers — never a table.
function MdStats({ spec }) {
  const tiles = Array.isArray(spec && spec.tiles)
    ? spec.tiles
        .filter((t) => t && t.label !== undefined && t.value !== undefined)
        .slice(0, 8)
    : [];
  if (!tiles.length)
    return (
      <div style={{ padding: 12, color: VIZ.muted, fontSize: 13 }}>
        (empty stats)
      </div>
    );
  return (
    <div
      style={{
        display: "grid",
        gridTemplateColumns: "repeat(auto-fit, minmax(132px, 1fr))",
        gap: 10,
        margin: "12px 0",
      }}
    >
      {tiles.map((t, i) => {
        const deltaStr =
          t.delta !== undefined && t.delta !== null ? String(t.delta) : null;
        const neg = deltaStr ? /^\s*[-−↓]/.test(deltaStr) : false;
        const good = t.delta_good !== undefined ? !!t.delta_good : !neg;
        return (
          <div
            key={i}
            style={{
              border: "1px solid var(--ds-border)",
              borderRadius: 12,
              padding: "12px 14px",
              background: "#fff",
              minWidth: 0,
            }}
          >
            <div
              style={{
                fontSize: 12,
                color: VIZ.sub,
                marginBottom: 4,
                overflow: "hidden",
                textOverflow: "ellipsis",
                whiteSpace: "nowrap",
              }}
            >
              {String(t.label)}
            </div>
            <div
              style={{
                fontSize: 25,
                fontWeight: 600,
                color: VIZ.ink,
                letterSpacing: "-0.02em",
                lineHeight: 1.15,
                wordBreak: "break-word",
              }}
            >
              {String(t.value)}
            </div>
            {deltaStr && (
              <div
                style={{
                  fontSize: 12,
                  fontWeight: 600,
                  marginTop: 4,
                  color: good ? VIZ.good : VIZ.bad,
                }}
              >
                {deltaStr}
              </div>
            )}
            {t.note !== undefined && t.note !== null && (
              <div style={{ fontSize: 11, color: VIZ.muted, marginTop: 4 }}>
                {String(t.note)}
              </div>
            )}
          </div>
        );
      })}
    </div>
  );
}

const MD = {
  h1: {
    fontSize: 20,
    fontWeight: 650,
    color: "var(--ds-gray-900)",
    margin: "18px 0 8px",
    letterSpacing: "-0.025em",
    lineHeight: 1.3,
  },
  h2: {
    fontSize: 17,
    fontWeight: 650,
    color: "var(--ds-gray-900)",
    margin: "16px 0 6px",
    letterSpacing: "-0.015em",
    lineHeight: 1.3,
  },
  h3: {
    fontSize: 15,
    fontWeight: 650,
    color: "var(--ds-gray-900)",
    margin: "14px 0 4px",
    lineHeight: 1.3,
  },
  h4: {
    fontSize: 14,
    fontWeight: 600,
    color: "var(--ds-gray-900)",
    margin: "12px 0 4px",
    lineHeight: 1.3,
  },
  p: { margin: "6px 0", lineHeight: 1.6 },
  ul: {
    margin: "6px 0 6px 4px",
    padding: 0,
    listStyle: "none",
    display: "flex",
    flexDirection: "column",
    gap: 2,
  },
  ol: {
    margin: "6px 0 6px 4px",
    padding: 0,
    listStyle: "none",
    display: "flex",
    flexDirection: "column",
    gap: 2,
  },
  liRow: { display: "flex", gap: 8, lineHeight: 1.6, alignItems: "flex-start" },
  bullet: { color: "var(--ds-gray-600)", flexShrink: 0, lineHeight: 1.6 },
  num: {
    color: "var(--ds-gray-700)",
    fontWeight: 600,
    fontVariantNumeric: "tabular-nums",
    flexShrink: 0,
    minWidth: 18,
    lineHeight: 1.6,
  },
  code: {
    background: "var(--ds-gray-100)",
    padding: "1px 6px",
    borderRadius: 4,
    fontSize: "0.88em",
    fontFamily: mono,
    color: "var(--ds-gray-900)",
    border: "1px solid var(--ds-border)",
  },
  preWrap: {
    margin: "10px 0",
    borderRadius: 8,
    overflow: "hidden",
    border: "1px solid var(--ds-gray-800)",
  },
  preLang: {
    background: "#292929",
    color: "#a1a1a1",
    padding: "6px 14px",
    fontSize: 11,
    fontWeight: 600,
    fontFamily: mono,
    textTransform: "lowercase",
    letterSpacing: "0.04em",
  },
  pre: {
    background: "#1f1f1f",
    color: "#ededed",
    padding: "12px 16px",
    overflow: "auto",
    fontSize: 12.5,
    lineHeight: 1.55,
    fontFamily: mono,
    margin: 0,
    whiteSpace: "pre",
  },
  blockquote: {
    borderLeft: "3px solid var(--ds-border-hover)",
    padding: "4px 0 4px 14px",
    margin: "10px 0",
    color: "var(--ds-gray-700)",
    fontStyle: "italic",
  },
  hr: {
    border: "none",
    borderTop: "1px solid var(--ds-border)",
    margin: "16px 0",
  },
  link: {
    color: "var(--ds-blue-700)",
    textDecoration: "underline",
    textUnderlineOffset: 2,
  },
  strong: { fontWeight: 650, color: "var(--ds-gray-900)" },
  em: { fontStyle: "italic" },
  strike: { textDecoration: "line-through", color: "var(--ds-gray-600)" },
  // Wrap is a horizontal-scroll container. Tables size to their content
  // (max-content) but stretch to at least the column width — so narrow tables
  // fill the space and wide tables get a horizontal scrollbar instead of
  // crushing their cells.
  tableWrap: {
    margin: "12px 0",
    border: "1px solid var(--ds-border)",
    borderRadius: 8,
    overflowX: "auto",
    maxWidth: "100%",
  },
  table: {
    borderCollapse: "collapse",
    minWidth: "100%",
    width: "max-content",
    fontSize: 13,
    background: "var(--ds-background-100)",
  },
  th: {
    background: "var(--ds-background-200)",
    padding: "10px 14px",
    textAlign: "left",
    fontWeight: 600,
    color: "var(--ds-gray-800)",
    borderBottom: "1px solid var(--ds-border)",
    fontSize: 12,
  },
  td: {
    padding: "10px 14px",
    borderBottom: "1px solid var(--ds-border)",
    color: "var(--ds-gray-800)",
    fontVariantNumeric: "tabular-nums",
  },
  trEven: { background: "var(--ds-background-200)" },
};

const splitTableRow = (line) => {
  const source = line.trim();
  const cells = [];
  let current = "";
  let inCode = false;

  for (let index = 0; index < source.length; index++) {
    const char = source[index];
    if (char === "`") {
      inCode = !inCode;
      current += char;
      continue;
    }
    if (char === "|" && !inCode) {
      let precedingSlashes = 0;
      for (
        let cursor = current.length - 1;
        cursor >= 0 && current[cursor] === "\\";
        cursor--
      )
        precedingSlashes++;
      if (precedingSlashes % 2 === 1) {
        current = `${current.slice(0, -1)}|`;
      } else {
        cells.push(current.trim());
        current = "";
      }
      continue;
    }
    current += char;
  }
  cells.push(current.trim());
  if (source.startsWith("|") && cells[0] === "") cells.shift();
  if (source.endsWith("|") && cells[cells.length - 1] === "") cells.pop();
  return cells;
};

const normalizeTableCells = (cells, columnCount) => {
  if (cells.length === columnCount) return cells;
  if (cells.length < columnCount)
    return [...cells, ...Array(columnCount - cells.length).fill("")];
  // If an AI response forgot to escape pipes inside a descriptive first cell
  // (campaign names are the common case), merge the overflow back into it.
  const firstCellParts = cells.length - columnCount + 1;
  return [
    cells.slice(0, firstCellParts).join(" | "),
    ...cells.slice(firstCellParts),
  ];
};
const isTableSeparator = (line) => {
  if (!line || !line.includes("|")) return false;
  const cells = splitTableRow(line);
  return cells.length > 0 && cells.every((c) => /^:?-+:?$/.test(c));
};
const isBlockLine = (line) =>
  line.startsWith("```") ||
  /^#{1,4}\s/.test(line) ||
  /^---+\s*$/.test(line) ||
  /^\*\*\*+\s*$/.test(line) ||
  line.startsWith(">") ||
  /^\s*[-*]\s+/.test(line) ||
  /^\s*\d+\.\s+/.test(line);

function renderInline(text, baseKey = 0) {
  if (!text) return null;
  const regex =
    /(`[^`]+`)|(\*\*[^*\n]+\*\*)|(\*[^*\n]+\*)|(_[^_\n]+_)|(~~[^~\n]+~~)|(\[[^\]]+\]\([^)\s]+\))/g;
  const out = [];
  let last = 0;
  let m;
  let k = baseKey;
  while ((m = regex.exec(text)) !== null) {
    if (m.index > last)
      out.push(<span key={k++}>{text.slice(last, m.index)}</span>);
    const s = m[0];
    if (s.startsWith("`")) {
      out.push(
        <code key={k++} style={MD.code}>
          {s.slice(1, -1)}
        </code>,
      );
    } else if (s.startsWith("**")) {
      out.push(
        <strong key={k++} style={MD.strong}>
          {s.slice(2, -2)}
        </strong>,
      );
    } else if (s.startsWith("~~")) {
      out.push(
        <span key={k++} style={MD.strike}>
          {s.slice(2, -2)}
        </span>,
      );
    } else if (s.startsWith("[")) {
      const lm = s.match(/^\[([^\]]+)\]\(([^)\s]+)\)$/);
      if (lm)
        out.push(
          <a
            key={k++}
            href={lm[2]}
            target="_blank"
            rel="noopener noreferrer"
            style={MD.link}
          >
            {lm[1]}
          </a>,
        );
      else out.push(<span key={k++}>{s}</span>);
    } else if (s.startsWith("*") || s.startsWith("_")) {
      out.push(
        <em key={k++} style={MD.em}>
          {s.slice(1, -1)}
        </em>,
      );
    }
    last = m.index + s.length;
  }
  if (last < text.length) out.push(<span key={k++}>{text.slice(last)}</span>);
  return out.length > 0 ? out : text;
}

export default function renderMd(text) {
  if (!text) return text;
  const lines = text.split("\n");
  const out = [];
  let i = 0;
  let key = 0;
  while (i < lines.length) {
    const line = lines[i];

    // Fenced code block
    if (line.startsWith("```")) {
      const lang = line.slice(3).trim();
      const code = [];
      i++;
      while (i < lines.length && !lines[i].startsWith("```")) {
        code.push(lines[i]);
        i++;
      }
      i++;
      // Special-case ```chart / ```stats — parse JSON and render a visual
      // block. Fall back to a code block if the JSON is malformed.
      if (lang === "chart" || lang === "stats") {
        try {
          const spec = JSON.parse(code.join("\n"));
          out.push(
            lang === "stats" ? (
              <MdStats key={key++} spec={spec} />
            ) : (
              <MdChart key={key++} spec={spec} />
            ),
          );
          continue;
        } catch (e) {
          out.push(
            <div key={key++} style={MD.preWrap}>
              <div style={MD.preLang}>{lang} (invalid JSON)</div>
              <pre style={MD.pre}>{code.join("\n")}</pre>
            </div>,
          );
          continue;
        }
      }
      out.push(
        <div key={key++} style={MD.preWrap}>
          {lang && <div style={MD.preLang}>{lang}</div>}
          <pre style={MD.pre}>{code.join("\n")}</pre>
        </div>,
      );
      continue;
    }

    // Heading
    const h = line.match(/^(#{1,4})\s+(.*)$/);
    if (h) {
      const lvl = h[1].length;
      const inline = renderInline(h[2], 0);
      const k = key++;
      if (lvl === 1)
        out.push(
          <h1 key={k} style={MD.h1}>
            {inline}
          </h1>,
        );
      else if (lvl === 2)
        out.push(
          <h2 key={k} style={MD.h2}>
            {inline}
          </h2>,
        );
      else if (lvl === 3)
        out.push(
          <h3 key={k} style={MD.h3}>
            {inline}
          </h3>,
        );
      else
        out.push(
          <h4 key={k} style={MD.h4}>
            {inline}
          </h4>,
        );
      i++;
      continue;
    }

    // Horizontal rule
    if (/^---+\s*$/.test(line) || /^\*\*\*+\s*$/.test(line)) {
      out.push(<hr key={key++} style={MD.hr} />);
      i++;
      continue;
    }

    // Table: header | --- | rows
    if (
      line.includes("|") &&
      i + 1 < lines.length &&
      isTableSeparator(lines[i + 1])
    ) {
      const header = splitTableRow(line);
      const separator = normalizeTableCells(
        splitTableRow(lines[i + 1]),
        header.length,
      );
      const usesBoundaryPipes =
        line.trim().startsWith("|") && line.trim().endsWith("|");
      i += 2;
      const rows = [];
      while (
        i < lines.length &&
        lines[i].includes("|") &&
        lines[i].trim() !== ""
      ) {
        const rowLine = lines[i].trim();
        if (isBlockLine(rowLine)) break;
        if (
          usesBoundaryPipes &&
          !(rowLine.startsWith("|") && rowLine.endsWith("|"))
        )
          break;
        rows.push(normalizeTableCells(splitTableRow(lines[i]), header.length));
        i++;
      }
      const numericColumns = header.map((_, columnIndex) => {
        const values = rows
          .map((row) => (row[columnIndex] || "").trim())
          .filter(Boolean);
        return (
          columnIndex > 0 &&
          values.length > 0 &&
          values.every((value) =>
            /^[-+]?[$£€]?\s*\d[\d,]*(?:\.\d+)?(?:%|\/[A-Za-z]+)?$/.test(value),
          )
        );
      });
      const alignments = header.map((_, columnIndex) => {
        const marker = separator[columnIndex] || "";
        if (/^:.*:$/.test(marker)) return "center";
        if (/:$/.test(marker) || numericColumns[columnIndex]) return "right";
        return "left";
      });
      out.push(
        <div
          key={key++}
          className={`md-table-wrap${header.length >= 5 ? " is-wide" : ""}`}
          style={MD.tableWrap}
          role="region"
          aria-label={`${header[0] || "Data"} table`}
          tabIndex={0}
        >
          <table className="md-table" style={MD.table}>
            <thead>
              <tr>
                {header.map((c, j) => (
                  <th
                    key={j}
                    className={`${j === 0 ? "is-primary " : ""}${numericColumns[j] ? "is-numeric" : ""}`}
                    style={{ ...MD.th, textAlign: alignments[j] }}
                  >
                    {renderInline(c, 0)}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {rows.map((r, ri) => (
                <tr key={ri} style={ri % 2 === 1 ? MD.trEven : undefined}>
                  {r.map((c, ci) => (
                    <td
                      key={ci}
                      data-label={header[ci]}
                      className={`${ci === 0 ? "is-primary " : ""}${numericColumns[ci] ? "is-numeric" : ""}`}
                      style={{ ...MD.td, textAlign: alignments[ci] }}
                    >
                      {renderInline(c, 0)}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>,
      );
      continue;
    }

    // Blockquote
    if (line.startsWith(">")) {
      const q = [];
      while (i < lines.length && lines[i].startsWith(">")) {
        q.push(lines[i].replace(/^>\s?/, ""));
        i++;
      }
      out.push(
        <blockquote key={key++} style={MD.blockquote}>
          {renderInline(q.join(" "), 0)}
        </blockquote>,
      );
      continue;
    }

    // Unordered list
    if (/^\s*[-*]\s+/.test(line)) {
      const items = [];
      while (i < lines.length && /^\s*[-*]\s+/.test(lines[i])) {
        items.push(lines[i].replace(/^\s*[-*]\s+/, ""));
        i++;
      }
      out.push(
        <ul key={key++} style={MD.ul}>
          {items.map((it, j) => (
            <li key={j} style={MD.liRow}>
              <span style={MD.bullet}>•</span>
              <span>{renderInline(it, 0)}</span>
            </li>
          ))}
        </ul>,
      );
      continue;
    }

    // Ordered list
    if (/^\s*\d+\.\s+/.test(line)) {
      const items = [];
      while (i < lines.length && /^\s*\d+\.\s+/.test(lines[i])) {
        items.push(lines[i].replace(/^\s*\d+\.\s+/, ""));
        i++;
      }
      out.push(
        <ol key={key++} style={MD.ol}>
          {items.map((it, j) => (
            <li key={j} style={MD.liRow}>
              <span style={MD.num}>{j + 1}.</span>
              <span>{renderInline(it, 0)}</span>
            </li>
          ))}
        </ol>,
      );
      continue;
    }

    // Blank line
    if (line.trim() === "") {
      i++;
      continue;
    }

    // Paragraph (gather consecutive non-special lines)
    const para = [];
    while (
      i < lines.length &&
      lines[i].trim() !== "" &&
      !isBlockLine(lines[i])
    ) {
      para.push(lines[i]);
      i++;
    }
    out.push(
      <p key={key++} style={MD.p}>
        {renderInline(para.join(" "), 0)}
      </p>,
    );
  }
  return out;
}
