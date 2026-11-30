import { useState } from "react";
import { ArrowRight, Eye, EyeOff, LoaderCircle } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Alert, AlertDescription } from "@/components/ui/alert";
import googleMark from "../assets/google-g.png";
import { Brand } from "./Workspace";
import "./access.css";

// A folded ribbon drawn in the brand's two inks. It illustrates no account data.
const ribbon = Array.from({ length: 58 }, (_, index) => {
  const x = index / 57;
  const spine = 58 - 21 * x + 16 * Math.sin(2 * Math.PI * x - .35);
  const tilt = Math.cos(Math.PI * (1.38 * x + .05));
  const blueEdge = spine - 36 * tilt;
  const navyEdge = spine + 20 * tilt;
  return {
    "--blue-top": Math.min(blueEdge, spine) + "%",
    "--blue-height": Math.abs(blueEdge - spine) + "%",
    "--navy-top": Math.min(navyEdge, spine) + "%",
    "--navy-height": Math.abs(navyEdge - spine) + "%",
  };
});

function Password({ id, label, action, ...props }) {
  const [show, setShow] = useState(false);
  const Icon = show ? EyeOff : Eye;
  return (
    <div className="access-field access-password-field">
      <Label htmlFor={id}>{label}</Label>
      <div className="access-password">
        <Input id={id} {...props} type={show ? "text" : "password"} required />
        <Button aria-label={`${show ? "Hide" : "Show"} ${label.toLowerCase()}`}
          aria-pressed={show} variant="ghost" type="button" size="icon" onClick={() => setShow(!show)}>
          <Icon />
        </Button>
      </div>
      {action}
    </div>
  );
}

export function Access({ recovery, invite, email, setEmail, password, setPassword,
  confirmation, setConfirmation, onSubmit, onForgot, onGoogle, error, notice, busy }) {
  const title = recovery ? (invite ? "Create your password" : "Reset your password") : "Sign in";
  const submitLabel = recovery ? (busy ? "Saving…" : "Save password") : (busy ? "Signing in…" : "Sign in");
  return (
    <main className="v4-access access-screen">
      <div className="access-entry">
        <header className="access-brand"><Brand /></header>
        <div className="access-form-area">
          <section className="access-panel" aria-labelledby="access-title">
            <h1 id="access-title">{title}</h1>
            <p className="access-intro">{recovery ? email : "Use the account connected to your workspace."}</p>
            {notice && <Alert><AlertDescription>{notice}</AlertDescription></Alert>}

            {!recovery && <>
              <Button className="access-google" variant="outline" type="button" disabled={busy} onClick={onGoogle}>
                <img src={googleMark} alt="" width="20" height="20" /> Continue with Google
              </Button>
              <div className="access-divider"><span>or sign in with email</span></div>
            </>}

            <form onSubmit={onSubmit}>
              {!recovery && <div className="access-field">
                <Label htmlFor="auth-email">Email</Label>
                <Input id="auth-email" type="email" autoComplete="username" autoCapitalize="none" spellCheck={false}
                  value={email} onChange={e => setEmail(e.target.value)} required />
              </div>}
              <Password id="auth-password" label={recovery ? "New password" : "Password"}
                autoComplete={recovery ? "new-password" : "current-password"}
                minLength={recovery ? 8 : undefined} aria-describedby={recovery ? "access-password-hint" : undefined}
                action={!recovery && <Button className="access-forgot" type="button" variant="link"
                  onClick={onForgot}>Forgot password?</Button>}
                value={password} onChange={e => setPassword(e.target.value)} />
              {recovery && <>
                <Password id="auth-confirm" label="Confirm password" autoComplete="new-password"
                  minLength={8} value={confirmation} onChange={e => setConfirmation(e.target.value)} />
                <small id="access-password-hint">Use at least 8 characters.</small>
              </>}
              {error && <Alert variant="destructive"><AlertDescription>{error}</AlertDescription></Alert>}
              <Button className="access-submit" type="submit" disabled={busy}>
                {submitLabel} {busy ? <LoaderCircle className="access-spinner" /> : <ArrowRight />}
              </Button>
            </form>
          </section>
        </div>
      </div>
      <div className="access-art" aria-hidden="true">
        <div className="access-plot">
          <div className="access-ribbon">
            {ribbon.map((style, i) => <i key={i} style={style} />)}
          </div>
        </div>
      </div>
    </main>
  );
}
