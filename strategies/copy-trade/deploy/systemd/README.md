# Service units

These files are what is installed (compared on both machines on 2026-12-24). The website's unit is in
[`site/deploy/`](../../../../site/deploy/README.md).

| File | Machine | State | What it runs | Procedures |
|---|---|---|---|---|
| `pe-service.service` with its three `pe-service.service.d-*.conf` | trading server | enabled | `pe-service` | [`service-runbook.md`](../../docs/service-runbook.md) |
| `pe-service-live-canary.service` | trading server | installed, never enabled | the live canary, with its own user, state and credentials | [`canary-runbook.md`](../../docs/canary-runbook.md) |
| `pe-rank-loop-15m5m.service` | Forge, units of user `pi` | enabled | the ranking loop, from `~/prediction-markets-15m5m` | [`ranking-runbook.md`](../../docs/ranking-runbook.md) |
| `pe-rank-loop.service` | Forge, units of user `pi` | disabled | the same loop from the older checkout, `~/prediction-markets` | [`ranking-runbook.md`](../../docs/ranking-runbook.md) |
| `pe-t7-trim.service`, `pe-t7-trim.timer` | Forge | timer enabled | a weekly TRIM of the ranking cache's drive | below |

A drop-in `pe-service.service.d-<name>.conf` is installed as `/etc/systemd/system/pe-service.service.d/<name>.conf`.

## Why they look like this

**`pe-service`** starts through Bash, because its `.env` refers to other variables and systemd would not expand
them. It stops on SIGINT, the signal it handles, and gets 120 seconds to finish. It is not restarted after exit 78,
which means that a source checkpoint could not be invalidated or fenced off (`strategies/copy-trade/docs/service-runbook.md`). The key that opens the
sealed live credentials is a root-only file that systemd hands to the process.

**The ranking loops** are not restarted by systemd (`Restart=no`): a failure that the loop itself does not retry
needs a look. At boot they wait up to two minutes for the drive that holds the checkout. Only one loop may publish.
The units do not declare a conflict, because starting one would then stop the other in the middle of a cycle. The
units need `sudo loginctl enable-linger pi` once, so that they run without a login.

**`pe-t7-trim`**: after every boot or reconnect Linux treats this USB drive as unable to TRIM. The service checks
the drive's UUID, switches TRIM on and runs `fstrim`. The timer starts it on Wednesdays at 13:00, whatever the
loop is doing.

## Install or change a unit

On Forge as `pi`, in the checkout, between cycles:

```bash
unit=pe-rank-loop-15m5m.service
systemd-analyze --user --recursive-errors=yes verify "strategies/copy-trade/deploy/systemd/$unit" &&
  install -D -m 644 "strategies/copy-trade/deploy/systemd/$unit" ~/.config/systemd/user/"$unit" && systemctl --user daemon-reload
```

System units go to `/etc/systemd/system/`, need the owner's password, and take effect after
`sudo systemctl daemon-reload` and the next start.

Undo the TRIM timer:

```bash
( set -euo pipefail
sudo systemctl disable --now pe-t7-trim.timer
sudo systemctl stop pe-t7-trim.service
while pgrep -x fstrim; do sleep 2; done
test "$(findmnt -no UUID /mnt/t7)" = e949beec-b3b5-457f-87d2-c041365d554d
mode=$(ls /sys/block/"$(lsblk -no PKNAME "$(findmnt -no SOURCE /mnt/t7)")"/device/scsi_disk/*/provisioning_mode)
echo full | sudo tee "$mode"
sudo rm -f /etc/systemd/system/pe-t7-trim.service /etc/systemd/system/pe-t7-trim.timer
sudo systemctl daemon-reload )
```
