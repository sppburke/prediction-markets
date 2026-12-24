// The next-auth v5 handlers serve the Google OAuth redirect URI configured in GCP,
// `https://<domain>/api/auth/callback/google`.
import { handlers } from "@/auth";

export const { GET, POST } = handlers;
