// next-auth v5 (Auth.js) uses Google OAuth and JWT sessions for the admin and authorized viewers.
// Behind the nginx TLS proxy, `trustHost: true` lets next-auth derive the HTTPS origin from
// forwarded request headers. Google credentials are read when the provider is configured.
// The service-role client is created only when an account lookup is needed.
//
// Gates: `authorized` is Edge-safe and checks session presence only; `signIn` admits the hard-coded
// admin or exactly one account.login_email match through the service-role client. Live/account
// authorization is deliberately re-resolved on each protected request by lib/authz.ts.
import NextAuth from "next-auth";
import Google from "next-auth/providers/google";

import { buildAuthCallbacks, type LoginEmailLookup } from "@/lib/auth";
import { getServiceRoleSupabase } from "@/lib/supabase-server";

const lookupLoginEmail: LoginEmailLookup = async (normalizedEmail) => {
  const supabase = getServiceRoleSupabase();
  const { data, error } = await supabase
    .from("accounts")
    .select("account_id, login_email")
    .eq("login_email", normalizedEmail)
    .limit(2);
  return { rows: data ?? [], error };
};

export const authCallbacks = buildAuthCallbacks(lookupLoginEmail);

export const { handlers, auth, signIn, signOut } = NextAuth({
  trustHost: true,
  providers: [
    Google({
      clientId: process.env.AUTH_GOOGLE_CLIENT_ID,
      clientSecret: process.env.AUTH_GOOGLE_CLIENT_SECRET,
    }),
  ],
  session: { strategy: "jwt" },
  callbacks: authCallbacks,
});
