import { useState } from "react";
import { Eye, EyeOff } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { Brand } from "./Workspace";

function Password({ label, confirm = false, ...props }) {
  const [show, setShow] = useState(false);
  const Icon = show ? EyeOff : Eye;
  return (
    <div className="v4-field">
      <Label htmlFor={props.id}>{label}</Label>
      <div className="v4-password">
        <Input {...props} type={show ? "text" : "password"} required />
        <Button
          aria-label={`${show ? "Hide" : "Show"} ${label.toLowerCase()}`}
          aria-pressed={show}
          variant="ghost"
          type="button"
          size="icon"
          onClick={() => setShow(!show)}
        >
          <Icon />
        </Button>
      </div>
    </div>
  );
}
export function Access({
  recovery,
  invite,
  email,
  setEmail,
  password,
  setPassword,
  confirmation,
  setConfirmation,
  onSubmit,
  onForgot,
  onGoogle,
  error,
  notice,
  busy,
}) {
  return (
    <main className="v4-access">
      <header>
        <Brand />
      </header>
      <section>
        <h1>
          {recovery
            ? invite
              ? "Create your password"
              : "Reset your password"
            : "Sign in"}
        </h1>
        <p>{recovery ? email : "Access your Shumard Analytics workspace."}</p>
        {notice && (
          <Alert>
            <AlertDescription>{notice}</AlertDescription>
          </Alert>
        )}
        <form onSubmit={onSubmit}>
          {!recovery && (
            <div className="v4-field">
              <Label htmlFor="auth-email">Email</Label>
              <Input
                id="auth-email"
                type="email"
                autoComplete="username"
                value={email}
                onChange={(e) => setEmail(e.target.value)}
                required
              />
            </div>
          )}
          <Password
            id="auth-password"
            label={recovery ? "New password" : "Password"}
            autoComplete={recovery ? "new-password" : "current-password"}
            minLength={recovery ? 8 : undefined}
            value={password}
            onChange={(e) => setPassword(e.target.value)}
          />
          {recovery && (
            <>
              <Password
                id="auth-confirm"
                label="Confirm password"
                autoComplete="new-password"
                minLength={8}
                value={confirmation}
                onChange={(e) => setConfirmation(e.target.value)}
              />
              <small>Use at least 8 characters.</small>
            </>
          )}
          {error && (
            <Alert variant="destructive">
              <AlertDescription>{error}</AlertDescription>
            </Alert>
          )}
          <Button type="submit" disabled={busy}>
            {recovery
              ? busy
                ? "Saving…"
                : "Save password"
              : busy
                ? "Signing in…"
                : "Sign in"}
          </Button>
        </form>
        {!recovery && (
          <>
            <Button variant="link" onClick={onForgot}>
              Forgot password?
            </Button>
            <div className="v4-auth-divider">
              <span>or</span>
            </div>
            <Button variant="outline" onClick={onGoogle}>
              Continue with Google
            </Button>
          </>
        )}
      </section>
    </main>
  );
}
