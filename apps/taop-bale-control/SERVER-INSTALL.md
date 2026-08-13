# TAOP Bale Control — install as a toptown-ops module

Target: `clawadmin@vmi3161426`, module path
`~/.openclaw/workspace/toptown-ops/apps/taop-bale-control`, default port **8090**.

## 1. Upload the bundle from your Windows PC

In PowerShell:

```powershell
scp "C:\Users\Vertex AL Labs\Downloads\taop-bale-control-server.zip" clawadmin@vmi3161426:~/
```

## 2. Unzip into toptown-ops

On the server (`ssh clawadmin@vmi3161426`):

```bash
mkdir -p ~/.openclaw/workspace/toptown-ops/apps/taop-bale-control
unzip -o ~/taop-bale-control-server.zip -d ~/.openclaw/workspace/toptown-ops/apps/taop-bale-control
cd ~/.openclaw/workspace/toptown-ops/apps/taop-bale-control
```

## 3. Install and build

```bash
bash server/install.sh
```

This checks Node 20+ (prints the install command if missing), writes a `.env`
with a fresh auth secret, installs dependencies, and builds a plain Node
server. First run takes a few minutes.

## 4. Test it

```bash
bash server/start.sh
```

Browse to `http://<server-ip>:8090` (the exact URL is in `.env` as
`BETTER_AUTH_URL`). Sign in with a demo account, e.g. `manager@taop.local` /
`demo1234`. Ctrl+C stops it.

If the server has a firewall (ufw), open the port: `sudo ufw allow 8090/tcp`.

## 5. Run it permanently (systemd)

```bash
sudo cp server/taop-bale.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now taop-bale
systemctl status taop-bale        # check it's active
journalctl -u taop-bale -f        # follow logs
```

After code updates: re-run `bash server/install.sh`, then
`sudo systemctl restart taop-bale`.

## Important notes

- **Data lives in `data/pglite/`** (embedded Postgres, persistent on disk).
  Back this folder up — it is the entire database. To use a real Postgres
  instead, set `DATABASE_URL` in `.env` and restart; migrations apply on build.
- **Change the demo passwords** (or deactivate unused demo accounts on the
  Users page as administrator) before staff use it. Demo logins:
  clerk / supervisor / manager / accounts / procurement / admin `@taop.local`,
  all `demo1234`.
- Demo suppliers/invoices/bales are seeded on first run as worked examples;
  real invoices and bales are entered alongside them.
- If you later put a domain or reverse proxy in front, update
  `BETTER_AUTH_URL` in `.env` to that public URL and restart the service —
  sign-in checks the browser origin against it.
- GP policy bands (default 40 / 30 / 25 per the SOP) are editable in-app on
  the Policies page by a manager/administrator.
- Landed cost is entered **per kg** on invoice lines: K775 per 45 kg bale
  = **K17.2222/kg**.
