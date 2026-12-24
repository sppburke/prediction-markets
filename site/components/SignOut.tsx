"use client";

// The sign-out control uses next-auth's client `signOut()` to avoid a raw link to the
// API route (which trips next/no-html-link-for-pages).
import { signOut } from "next-auth/react";

export function SignOut() {
  return (
    <button type="button" onClick={() => signOut()} className="hover:text-accent">
      sign out
    </button>
  );
}
