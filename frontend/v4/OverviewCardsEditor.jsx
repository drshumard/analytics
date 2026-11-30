import { useState } from "react";
import { ArrowDown, ArrowUp, Search } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Checkbox } from "@/components/ui/checkbox";
import { Input } from "@/components/ui/input";
import { WorkflowPanel } from "./WorkflowPanel";
import "./overview-cards-editor.css";

export default function OverviewCardsEditor({ catalog, selected, onSave, onCancel }) {
  const [keys, setKeys] = useState(() => selected.map(metric => metric.key));
  const [query, setQuery] = useState("");
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const byKey = new Map(catalog.map(metric => [metric.key, metric]));
  const options = [...keys, ...catalog.map(metric => metric.key).filter(key => !keys.includes(key))]
    .map(key => byKey.get(key)).filter(metric => metric?.label.toLowerCase().includes(query.trim().toLowerCase()));

  function move(index, direction) {
    const next = [...keys];
    [next[index], next[index + direction]] = [next[index + direction], next[index]];
    setKeys(next);
  }
  async function save(event) {
    event.preventDefault();
    if (saving) return;
    setSaving(true);
    setError("");
    try {
      await onSave(keys);
    } catch (cause) {
      setError(cause.message || "Your cards could not be saved. Try again.");
      setSaving(false);
    }
  }

  return (
    <WorkflowPanel dialog title="Edit cards" description="Choose the metrics for your workspace Overview."
      busy={saving} onDismiss={onCancel} onSubmit={save}>
      <div className="overview-card-search">
        <Search aria-hidden="true" />
        <Input aria-label="Search metrics" placeholder="Search metrics" value={query} onChange={event => setQuery(event.target.value)} />
      </div>
      <div className="wf-body overview-card-options">
        {options.map(metric => {
          const index = keys.indexOf(metric.key);
          const checked = index !== -1;
          return (
            <div key={metric.key} className="overview-card-option">
              <label>
                <Checkbox checked={checked} disabled={saving} onCheckedChange={on => setKeys(
                  on ? [...keys, metric.key] : keys.filter(key => key !== metric.key)
                )} aria-label={metric.label} />
                <span>{metric.label}</span>
              </label>
              {checked && <div className="overview-card-arrows">
                <Button type="button" variant="ghost" size="icon" disabled={saving || index === 0}
                  aria-label={`Move ${metric.label} up`} onClick={() => move(index, -1)}><ArrowUp /></Button>
                <Button type="button" variant="ghost" size="icon" disabled={saving || index === keys.length - 1}
                  aria-label={`Move ${metric.label} down`} onClick={() => move(index, 1)}><ArrowDown /></Button>
              </div>}
            </div>
          );
        })}
        {!options.length && <p className="overview-card-no-matches">No matching metrics.</p>}
      </div>
      <footer className="wf-actions">
        {error && <p role="alert" className="overview-card-error">{error}</p>}
        <Button type="button" variant="outline" disabled={saving} onClick={onCancel}>Cancel</Button>
        <Button type="submit" disabled={saving}>{saving ? "Saving…" : "Save changes"}</Button>
      </footer>
    </WorkflowPanel>
  );
}
