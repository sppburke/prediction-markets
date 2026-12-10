import { createClient, type SupabaseClient } from "@supabase/supabase-js";

// The site reads Supabase with the PUBLIC anon/publishable key, subject to the
// read-only RLS defined in scripts/supabase_schema.sql. The service-role secret
// key must never appear in this browser-capable module.
export const supabaseUrl = process.env.NEXT_PUBLIC_SUPABASE_URL ?? "";
export const supabaseAnonKey = process.env.NEXT_PUBLIC_SUPABASE_ANON_KEY ?? "";

/** True when both public env vars are set. */
export const supabaseConfigured = Boolean(supabaseUrl && supabaseAnonKey);

let client: SupabaseClient | null = null;

// Lazy + guarded: createClient throws on an empty URL, so we never construct it
// at module load. This keeps `next build` (which prerenders the client pages
// once) green with no env, and components fall back to a configuration notice.
export function getSupabase(): SupabaseClient | null {
  if (!supabaseConfigured) return null;
  if (!client) {
    client = createClient(supabaseUrl, supabaseAnonKey, {
      auth: { persistSession: false },
    });
  }
  return client;
}
