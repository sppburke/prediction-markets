"use client";

import { useEffect, useState } from "react";
import { formatAge } from "@/lib/format";

// Date, time and zone in the browser's locale, e.g. "Dec 9, 2026, 2:36 PM CST" in en-US, America/Chicago.
const LOCAL: Intl.DateTimeFormatOptions = {
  year: "numeric",
  month: "short",
  day: "numeric",
  hour: "numeric",
  minute: "2-digit",
  timeZoneName: "short",
};

/** An instant in the browser's local time, then its age. The server and the first browser render hold only "…", so
 * no server time zone reaches the page and hydration matches; the local text appears after mount. */
export function LocalTime({ iso }: { iso: string }) {
  const [mounted, setMounted] = useState(false);
  useEffect(() => setMounted(true), []);
  if (!mounted) return <time dateTime={iso}>…</time>;
  const ms = Date.parse(iso);
  const age = formatAge(ms / 1000, Date.now() / 1000);
  return (
    <>
      <time dateTime={iso}>{new Intl.DateTimeFormat(undefined, LOCAL).format(ms)}</time> ({age})
    </>
  );
}
