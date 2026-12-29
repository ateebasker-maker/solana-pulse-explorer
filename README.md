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

## Know before going public
- The default data source is the free official RPC. Solana says it is rate limited and not meant for production.
  Set `RPC_URL` (server side only, visitors never see it) if traffic grows.
- A first lookup takes minutes; saved data makes repeats fast. Two lookups run at a time.
- For large validators, inflation is fetched for the 320 largest stake accounts only (`MAX_REWARD_ACCOUNTS`).
  Delegator and MEV listings still cover every account.
- Block fees are estimated from sampled blocks, for recent epochs only. The service collects new epochs hourly
  for the 50 most recently searched validators, so history builds up while it runs.
- There is no per-visitor rate limit. Add one at your reverse proxy.
