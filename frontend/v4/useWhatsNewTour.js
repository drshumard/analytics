import { useEffect, useRef, useState } from "react";

const preferenceKey = "whats_new_v4";
const oneDay = 24 * 60 * 60 * 1000;

function tourState(userId, preference) {
  return {
    userId,
    preference,
    due: preference !== true && !(preference?.remindAfter > Date.now()),
  };
}

export default function useWhatsNewTour(auth, user) {
  const userId = user?.id;
  const cached = user?.user_metadata?.[preferenceKey];
  const completed = cached === true;
  const reminder = cached?.remindAfter;
  const step = cached?.step;
  const [state, setState] = useState(null);
  const [replayingFor, setReplayingFor] = useState(null);
  const revision = useRef(0);
  const activeAccount = useRef(userId);

  useEffect(() => {
    activeAccount.current = userId;
    return () => { activeAccount.current = null; };
  }, [userId]);

  useEffect(() => {
    if (!userId) {
      setState(null);
      setReplayingFor(null);
      return;
    }
    if (completed || reminder > Date.now()) {
      setState(tourState(userId, completed || { remindAfter: reminder, step }));
      return;
    }
    let active = true;
    const atRead = revision.current;
    async function checkProfile() {
      try {
        // A session cached on this device can predate a dismissal on another one.
        const { data, error } = await auth.getUser();
        if (active && atRead === revision.current && !error && data.user?.id === userId) {
          setState(tourState(userId, data.user.user_metadata?.[preferenceKey]));
        }
      } catch { /* Leave the report available and retry when connectivity returns. */ }
    }
    checkProfile();
    window.addEventListener("online", checkProfile);
    return () => {
      active = false;
      window.removeEventListener("online", checkProfile);
    };
  }, [auth, userId, completed, reminder, step]);

  const current = state?.userId === userId ? state : null;
  const replay = !!userId && replayingFor === userId;

  async function save(preference) {
    if (preference !== true || current?.preference !== true) {
      const { data: { session } } = await auth.getSession();
      if (!userId || session?.user.id !== userId) throw new Error("Your signed-in account has changed.");
      const { data, error } = await auth.updateUser({ data: { [preferenceKey]: preference } });
      if (error || data.user?.id !== userId) throw new Error("Your tour preference couldn’t be saved. Please try again.");
    }
    if (activeAccount.current !== userId) return;
    revision.current += 1;
    setState(tourState(userId, preference));
    setReplayingFor(null);
  }

  return {
    open: replay || !!current?.due,
    replay,
    show: () => setReplayingFor(userId),
    closeReplay: () => setReplayingFor(null),
    initialStep: replay ? "overview" : current?.preference?.step,
    dismiss: () => save(true),
    later: stepId => save({ remindAfter: Date.now() + oneDay, step: stepId }),
  };
}
