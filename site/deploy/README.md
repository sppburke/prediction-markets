# Deploying the website

> **Copy trading is intentionally stopped.** Inactivity is expected. Do not deploy, start, restore or
> resume these components without explicit owner authorization (`AGENTS.md`).

When active, it runs on the trading server beside `pe-service`: nginx answers
`https://polymarketpe.duckdns.org:3000` and passes requests to the unit `pe-site` on `127.0.0.1:3001`. Each
release has its own folder, `/home/sean/releases/<release>/site`; the launcher `/home/sean/pe-site-run.sh`
names the one that runs.

## Deploy a release

Only when copy trading is active and deployment is authorized, from a checkout of this repository after the
merge (set `merge_commit` to the reviewed full commit SHA):

```bash
merge_commit='<reviewed-merge-commit>'
bash site/deploy/release.sh "$merge_commit"
```

It builds that commit on the server in a folder of its own (about a minute), switches the launcher, restarts
`pe-site` (about a second without the site) and waits until this release answers. The last line is
`serving ... (before: ...)`. If the release does not answer, the script goes back to the one that answered last
(`/home/sean/pe-site-last-good`), as it was built, and fails. Its last line then names the release that serves, or says
`THE WEBSITE IS DOWN`: tell the owner at once. After an interruption run it again; a release that already serves is not
restarted. It refuses a commit that does not contain the installed one: to go back, name the older commit and add
`--back`.

Then open the site, sign in and look at what you changed.

A release takes about 700 MB. Delete old ones, but keep the one that runs, which
`readlink /proc/$(systemctl show pe-site -p MainPID --value)/cwd` names, and the one before it.

## Settings

`.env.production` in the folder of the release, readable only by its owner. A release takes over the settings of
the one that runs. [.env.example](../.env.example) lists the names. To change a value, edit the file in the folder
that runs and `sudo -n systemctl restart pe-site`. `NEXT_PUBLIC_*` values are built in, so they need a new release.

`PE_AGE_RECIPIENT` is the public half of the key that seals account credentials; `pe-service` holds the
private half. Once an account has been armed, never change either
([live trading](../../strategies/copy-trade/docs/service-runbook.md)).

## Set up a new server

The address of the server and its name stand in `release.sh`, `nginx-pe-site.conf`, the certificate, `AUTH_URL` and
Google's settings. Change them together.

1. Install nginx and Node 24 (through nvm, for the user `sean`).
2. Create a Google OAuth client of type "Web application" with the redirect address
   `https://<host>:3000/api/auth/callback/google`.
3. Build a release folder by hand once, named `pe-1-<first 12 digits of its commit>`, with its `.env.production`
   (mode 600).
4. Copy [`pe-site-run.sh`](pe-site-run.sh) to `/home/sean/`, executable, with the name of that folder in place of
   `<release>`. Then copy [`pe-site.service`](pe-site.service) to `/etc/systemd/system/` and run the command in its
   second line.
5. Install the units of `pe-service` and of the canary as well ([`strategies/copy-trade/deploy/systemd/`](../../strategies/copy-trade/deploy/systemd/README.md)),
   then run `strategies/copy-trade/deploy/vps_grant_pe_service_sudo.sh` as its first lines say. It wants to see all three units.
6. Issue the certificate with acme.sh and install it as below.
7. Install [`nginx-pe-site.conf`](nginx-pe-site.conf) as its first lines say.

## Certificate

acme.sh renews it every two months from the user's crontab. nginx keeps the old certificate until it is
reloaded, so the renewal has to do that:

```bash
~/.acme.sh/acme.sh --install-cert -d polymarketpe.duckdns.org --ecc \
  --fullchain-file ~/pe-site-tls/fullchain.pem --key-file ~/pe-site-tls/key.pem \
  --reloadcmd "sudo -n /usr/bin/systemctl reload nginx"
```

`strategies/copy-trade/deploy/vps_grant_pe_service_sudo.sh` allows this reload without a password, besides the control of our own units.
Check what visitors get:

```bash
echo | openssl s_client -connect polymarketpe.duckdns.org:3000 2>/dev/null | openssl x509 -noout -enddate
```

## If the administrator's Google account is lost

There is no other way in. Change `ALLOWED_EMAIL` in `site/lib/auth.ts` and its test, and deploy.
