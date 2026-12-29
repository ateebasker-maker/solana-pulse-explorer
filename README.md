# SOL Pulse Explorer

One Python service that collects Solana data, saves it in SQLite and serves the website. No packages to install.

```bash
python3 server.py
```

Then open http://localhost:8000. To publish it, run it on a server behind HTTPS (or use the Dockerfile and mount a disk at /data).

```bash
docker build -t sol-pulse . && docker run -p 8000:8000 -v solpulse:/data sol-pulse
```

Settings are environment variables, listed at the top of `server.py`.

## Exact block fees (Google BigQuery)
1. In a Google Cloud project, enable the BigQuery API.
2. Create a service account with only the **BigQuery Job User** role, and download a JSON key.
3. Set `GOOGLE_CREDENTIALS_JSON` to the file's contents as a secret environment variable. Never commit the file.
4. In Google Cloud, also set a budget alert and a BigQuery daily query quota: the app's own monthly count
   resets if its database is lost.

## Know before going public
- The default data source is the free official RPC. Solana says it is rate limited and not meant for production.
  Set `RPC_URL` (server side only, visitors never see it) if traffic grows.
- A first lookup takes minutes; saved data makes repeats fast. Two lookups run at a time.
- For large validators, inflation is fetched for the 320 largest stake accounts only (`MAX_REWARD_ACCOUNTS`).
  Delegator and MEV listings still cover every account.
- Block fees are estimated from sampled blocks, for recent epochs only. The service collects new epochs hourly
  for the 50 most recently searched validators, so history builds up while it runs.
- Spending guards: `DAILY_BUDGET`, `MAX_NEW_EPOCHS`, `LOOKUPS_PER_HOUR` (see `server.py`). The per-visitor limit
  relies on an address a determined visitor can fake, so the daily budget is the real cap. Also set a spend limit
  with your RPC provider.
- Keep the data on a persistent disk. On a host without one, `READ_ONLY=1` serves only what is already saved.
