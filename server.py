#!/usr/bin/env python3
"""SOL Pulse Explorer backend: collects Solana data, saves it in SQLite, serves the website.
Standard library only, except for the optional BigQuery block fees (pip install "google-auth[requests]").  Run: python3 server.py   then open http://localhost:8000
Settings (environment variables, all optional):
  PORT=8000  HOST=127.0.0.1  DB=sol.db
  RPC_URL   server-side RPC (a paid one makes it much faster; visitors never see it)
  RPS=4     requests per second sent to the RPC
  MAX_REWARD_ACCOUNTS=320   largest stake accounts to fetch inflation rewards for, per validator
  BLOCK_SAMPLES=8           blocks read per epoch to estimate the validator's priority fees
Spending guards:
  DAILY_BUDGET=20000        most data source requests per UTC day (a request is not always one credit)
  MAX_NEW_EPOCHS=8          most not-yet-saved epochs one search fetches; older ones are filled in later
  LOOKUPS_PER_HOUR=20       new lookups allowed per visitor
  TRUST_PROXY=0             set to 1 behind a host's proxy (Render) to read the visitor address
  READ_ONLY=0               set to 1 to serve saved results only and never call the data source
Exact block fees from Google BigQuery (optional; without it recent epochs are estimated from sampled blocks):
  GOOGLE_CREDENTIALS_JSON   contents of a service account key file. Keep it secret.
  BQ_MAX_GB=100             a query that would scan more than this is not run
  BQ_MONTHLY_GB=900         stop querying after this much in a calendar month
"""
import decimal, gzip, json, os, re, sqlite3, threading, time, datetime, urllib.request, urllib.error
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

HERE = os.path.dirname(os.path.abspath(__file__))
RPC_URL = os.environ.get("RPC_URL", "https://api.mainnet.solana.com")
KOBE = "https://kobe.mainnet.jito.network/api/v1/"
STAKE = "Stake11111111111111111111111111111111111111"
VOTE = "Vote111111111111111111111111111111111111111"
U64_MAX = "18446744073709551615"
SPE_DEFAULT = 432000
RPS = float(os.environ.get("RPS", 4))
MAX_ACCOUNTS = int(os.environ.get("MAX_REWARD_ACCOUNTS", 320))
SAMPLES = int(os.environ.get("BLOCK_SAMPLES", 8))
MAX_DAYS = 370
DAILY_BUDGET = int(os.environ.get("DAILY_BUDGET", 20000))
MAX_NEW_EPOCHS = int(os.environ.get("MAX_NEW_EPOCHS", 8))
LOOKUPS_PER_HOUR = int(os.environ.get("LOOKUPS_PER_HOUR", 20))
TRUST_PROXY = os.environ.get("TRUST_PROXY") == "1"
READ_ONLY = os.environ.get("READ_ONLY") == "1"
FRESH_SECONDS = 600
BQ_KEY = os.environ.get("GOOGLE_CREDENTIALS_JSON", "")
BQ_MAX_GB = float(os.environ.get("BQ_MAX_GB", 100))
BQ_MONTHLY_GB = float(os.environ.get("BQ_MONTHLY_GB", 900))
BASE58 = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,90}$")

class UserError(Exception):
    """A message that is safe to show to visitors."""

# ---------------------------------------------------------------- storage
db = sqlite3.connect(os.environ.get("DB", os.path.join(HERE, "sol.db")), check_same_thread=False)
db_lock = threading.Lock()
db.executescript("""
PRAGMA journal_mode=WAL;
PRAGMA busy_timeout=5000;
CREATE TABLE IF NOT EXISTS cache(key TEXT PRIMARY KEY, value TEXT, expires REAL);
CREATE TABLE IF NOT EXISTS rewards(account TEXT, epoch INT, amount INT, block INT, PRIMARY KEY(account,epoch));
CREATE TABLE IF NOT EXISTS claims(vote TEXT, epoch INT, account TEXT, withdrawer TEXT, mev INT, prio INT, PRIMARY KEY(vote,epoch,account));
CREATE TABLE IF NOT EXISTS priority(vote TEXT, epoch INT, lamports INT, PRIMARY KEY(vote,epoch));
CREATE TABLE IF NOT EXISTS watch(vote TEXT PRIMARY KEY, seen REAL);
CREATE TABLE IF NOT EXISTS members(vote TEXT, account TEXT, withdrawer TEXT, stake INT, first_epoch INT, last_epoch INT, PRIMARY KEY(vote,account));
CREATE TABLE IF NOT EXISTS backfill(vote TEXT, epoch INT, PRIMARY KEY(vote,epoch));
CREATE TABLE IF NOT EXISTS budget(day TEXT PRIMARY KEY, used INT);
CREATE TABLE IF NOT EXISTS blockfees(node TEXT, epoch INT, lamports INT, PRIMARY KEY(node,epoch));
CREATE TABLE IF NOT EXISTS bqusage(month TEXT PRIMARY KEY, bytes INT);
CREATE TABLE IF NOT EXISTS saved(query TEXT, start TEXT, finish TEXT, span INT, created REAL, body TEXT, PRIMARY KEY(query,start,finish));
""")

def q(sql, args=()):
    with db_lock:
        rows = db.execute(sql, args).fetchall()
        db.commit()
        return rows

def qmany(sql, rows):
    with db_lock:
        db.executemany(sql, rows)
        db.commit()

def cached(key, ttl, make):
    """ttl=None keeps the value for good (only for data that can no longer change)."""
    hit = q("SELECT value FROM cache WHERE key=? AND (expires IS NULL OR expires>?)", (key, time.time()))
    if hit:
        return json.loads(hit[0][0])
    value = make()
    if value is not None:
        q("REPLACE INTO cache(key,value,expires) VALUES(?,?,?)", (key, json.dumps(value), None if ttl is None else time.time() + ttl))
    return value

# ---------------------------------------------------------------- upstream
pace_lock, next_slot = threading.Lock(), [0.0]

def pace():
    with pace_lock:
        now = time.time()
        at = max(now, next_slot[0])
        next_slot[0] = at + 1 / RPS
    time.sleep(max(0, at - now))

def today():
    return datetime.datetime.now(datetime.timezone.utc).date().isoformat()

def used_today():
    row = q("SELECT used FROM budget WHERE day=?", (today(),))
    return row[0][0] if row else 0

def spend():
    """Circuit breaker: every outgoing request is counted, and nothing goes out past the daily budget."""
    if READ_ONLY:
        raise UserError("This explorer is showing saved results only.")
    with db_lock:
        day = today()
        db.execute("INSERT OR IGNORE INTO budget VALUES(?,0)", (day,))
        ok = db.execute("UPDATE budget SET used=used+1 WHERE day=? AND used<?", (day, DAILY_BUDGET)).rowcount
        db.commit()
    if not ok:
        raise UserError("Today's data budget is used up. Saved results still work; new lookups resume at 00:00 UTC.")

def http_json(url, body=None, timeout=60):
    req = urllib.request.Request(url, data=json.dumps(body).encode() if body else None,
                                 headers={"Content-Type": "application/json", "User-Agent": "sol-pulse"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.load(r)

class RpcError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code

def rpc(method, params=(), attempts=8):
    for n in range(attempts):
        spend()
        pace()
        try:
            res = http_json(RPC_URL, {"jsonrpc": "2.0", "id": 1, "method": method, "params": list(params)}, 90)
        except urllib.error.HTTPError as e:
            if e.code not in (429, 500, 502, 503, 504):
                raise UserError(f"The data source refused the request (HTTP {e.code}).")
            retry = e.headers.get("Retry-After", "")
            time.sleep(min(int(retry) if retry.isdigit() else 2 * (n + 1), 30))
            continue
        except (OSError, ValueError):
            time.sleep(2 * (n + 1))
            continue
        err = res.get("error")
        if not err:
            return res.get("result")
        if err.get("code") not in (-32004, -32005):   # block not available yet / node behind: retry
            raise RpcError(err.get("code"), err.get("message", "RPC error"))
        time.sleep(1 + n)
    raise UserError("The data source is busy. Please try again in a minute.")

def kobe(path):
    for n in range(4):
        spend()
        try:
            return http_json(KOBE + path)
        except (OSError, ValueError):
            time.sleep(2 * (n + 1))
    return None

pool = ThreadPoolExecutor(6)

# ---------------------------------------------------------------- chain helpers
def epoch_info():
    return cached("epochInfo", 60, lambda: rpc("getEpochInfo"))

def vote_accounts():
    def load():
        r = rpc("getVoteAccounts")
        out = {}
        for delinquent, key in ((False, "current"), (True, "delinquent")):
            for v in r[key]:
                out[v["votePubkey"]] = {"vote": v["votePubkey"], "node": v["nodePubkey"], "stake": v["activatedStake"],
                                        "commission": v["commission"], "delinquent": delinquent}
        return out
    return cached("voteAccounts", 600, load)

def epoch_start(epoch):
    def load():
        blocks = rpc("getBlocksWithLimit", [epoch * SPE_DEFAULT, 1])
        if not blocks:
            raise UserError(f"Epoch {epoch} has no blocks yet. Try an earlier end date.")
        return rpc("getBlockTime", [blocks[0]])
    return cached(f"epochStart:{epoch}", None, load)

def epochs_paid_between(start_ts, end_ts):
    """Rewards of epoch E are paid when epoch E+1 starts."""
    current = epoch_info()["epoch"]
    def first(test):
        lo, hi = max(1, current - 600), current + 1
        while lo < hi:
            mid = (lo + hi) // 2
            if test(epoch_start(mid)):
                hi = mid
            else:
                lo = mid + 1
        return lo
    a, b = first(lambda t: t >= start_ts), first(lambda t: t > end_ts)
    return list(range(b - 2, a - 2, -1))

def stake_accounts(offset, key):
    """Stake accounts matching one pubkey at a byte offset (124 = voter, 44 = withdraw authority),
    including deactivated ones, which still name the validator."""
    def load():
        rows = rpc("getProgramAccounts", [STAKE, {"encoding": "jsonParsed", "filters": [
            {"dataSize": 200}, {"memcmp": {"offset": offset, "bytes": key}}]}])
        current, out = epoch_info()["epoch"], []
        for a in rows:
            info = a["account"]["data"]["parsed"]["info"]
            d = (info.get("stake") or {}).get("delegation")
            if d:
                ends = None if d["deactivationEpoch"] == U64_MAX else int(d["deactivationEpoch"])
                out.append({"account": a["pubkey"], "withdrawer": info["meta"]["authorized"]["withdrawer"],
                            "voter": d["voter"], "stake": int(d["stake"]), "ends": ends,
                            "active": ends is None or ends >= current})
        return sorted(out, key=lambda x: -x["stake"])
    return cached(f"allstakes:{offset}:{key}", 900, load)

def delegated_accounts(offset, key):
    return [a for a in stake_accounts(offset, key) if a["active"]]

def rewards_for(accounts, epochs, progress):
    """Fill the rewards table, asking only for what is not saved yet."""
    jobs = []
    for e in epochs:
        have = {r[0] for r in q("SELECT account FROM rewards WHERE epoch=?", (e,))}
        missing = [a for a in accounts if a not in have]
        jobs += [(e, missing[i:i + 32]) for i in range(0, len(missing), 32)]   # RPC limit is 32
    latest = epoch_info()["epoch"] - 1
    failed = set()
    def run(job):
        e, chunk = job
        try:
            res = rpc("getInflationReward", [chunk, {"epoch": e}])
        except (RpcError, UserError):
            failed.add(e)
            return
        rows = []
        for account, r in zip(chunk, res):
            if r:
                block = r.get("blockRewardAmount") or 0
                rows.append((account, e, r["amount"] - block, block))
            elif e < latest:       # payouts for the newest epoch may still be arriving
                rows.append((account, e, 0, 0))
        qmany("REPLACE INTO rewards VALUES(?,?,?,?)", rows)
    for n, _ in enumerate(pool.map(run, jobs), 1):
        progress(f"Inflation rewards: {n} of {len(jobs)}")
    saved = {}
    for account in accounts:
        for e, amount, block in q("SELECT epoch,amount,block FROM rewards WHERE account=?", (account,)):
            saved[account, e] = (amount, block)
    return saved, failed

def claims_for(vote, epochs, progress):
    """Jito's per stake account MEV and priority fee distribution."""
    current = epoch_info()["epoch"]
    missing = set()
    for n, e in enumerate(epochs, 1):
        progress(f"MEV records: epoch {n} of {len(epochs)}")
        if q("SELECT 1 FROM cache WHERE key=? AND (expires IS NULL OR expires>?)", (f"claims:{vote}:{e}", time.time())):
            continue
        rows, page = [], 1
        while True:
            res = kobe(f"staker_rewards?validator_vote_account={vote}&epoch={e}&limit=1000&page={page}")
            if res is None:
                missing.add(e)
                break
            got = res.get("rewards") or []
            rows += [(vote, e, x["claimant"], x["withdraw_authority"], x["amount"], x.get("priority_fee_amount") or 0)
                     for x in got if x["claimant"] != vote]
            if len(got) < 1000:
                break
            page += 1
        if e in missing:
            continue
        qmany("REPLACE INTO claims VALUES(?,?,?,?,?,?)", rows)
        final = rows or e < current - 3
        q("REPLACE INTO cache(key,value,expires) VALUES(?,?,?)", (f"claims:{vote}:{e}", "1", None if final else time.time() + 1800))
    out = {}
    for e in epochs:
        for account, withdrawer, mev, prio in q("SELECT account,withdrawer,mev,prio FROM claims WHERE vote=? AND epoch=?", (vote, e)):
            out[account, e] = (mev, prio, withdrawer)
    return out, missing

def priority_fees(vote, node, epochs, progress):
    """Estimated priority fees earned from producing blocks. RPC nodes only know the leader schedule of
    recent epochs, so results are saved while they can still be computed."""
    out = {}
    for n, e in enumerate(epochs, 1):
        progress(f"Block fees: epoch {n} of {len(epochs)}")
        hit = q("SELECT lamports FROM priority WHERE vote=? AND epoch=?", (vote, e))
        if hit:
            out[e] = hit[0][0]
            continue
        try:
            slots = (rpc("getLeaderSchedule", [e * SPE_DEFAULT, {"identity": node}]) or {}).get(node)
            if not slots:
                continue
            picks = [slots[int((i + .5) * len(slots) / SAMPLES)] for i in range(SAMPLES)] if len(slots) > SAMPLES else slots
            def fee(i):
                try:
                    block = rpc("getBlock", [e * SPE_DEFAULT + i, {"encoding": "json", "transactionDetails": "accounts",
                                                              "rewards": False, "maxSupportedTransactionVersion": 1}])
                except RpcError as err:
                    if err.code in (-32007, -32009):   # skipped slot earns nothing
                        return 0
                    raise
                return sum(max(0, t["meta"]["fee"] - 5000 * len(t["transaction"]["signatures"])) for t in block["transactions"])
            fees = list(pool.map(fee, picks))
            out[e] = round(sum(fees) / len(fees) * len(slots))
            q("REPLACE INTO priority VALUES(?,?,?)", (vote, e, out[e]))
        except (RpcError, UserError):
            continue
    return out

# ---------------------------------------------------------------- exact block fees (BigQuery)
bq_lock = threading.Lock()
bq_http = None

def bq_request(method, path, body=None):
    global bq_http
    if bq_http is None:
        from google.oauth2 import service_account
        from google.auth.transport.requests import AuthorizedSession
        info = json.loads(BQ_KEY)
        creds = service_account.Credentials.from_service_account_info(info, scopes=["https://www.googleapis.com/auth/bigquery"])
        bq_http = (AuthorizedSession(creds), f"https://bigquery.googleapis.com/bigquery/v2/projects/{info['project_id']}")
    session, base = bq_http
    reply = session.request(method, base + path, json=body, timeout=120)
    if reply.status_code != 200:
        raise RuntimeError(f"BigQuery HTTP {reply.status_code}: {reply.text[:300]}")
    return reply.json()

def bq_fee_sql(first, last, start_ts, end_ts):
    # every validator at once: the scan costs the same, and later searches then cost nothing.
    # DISTINCT because the public table can repeat rows. Only numbers we computed go into the text.
    return f"""SELECT pubkey, DIV(block_slot, 432000) AS epoch, SUM(lamports) AS lamports, COUNT(*) AS blocks
FROM (SELECT DISTINCT block_slot, pubkey, lamports
      FROM `bigquery-public-data.crypto_solana_mainnet_us.Block Rewards`
      WHERE block_timestamp >= TIMESTAMP_SECONDS({int(start_ts)}) AND block_timestamp < TIMESTAMP_SECONDS({int(end_ts)})
        AND reward_type = 'Fee' AND DIV(block_slot, 432000) BETWEEN {int(first)} AND {int(last)})
GROUP BY pubkey, epoch"""

def bq_fetch(epochs, progress):
    """Save the block fees of every validator for these epochs. Returns a note if it could not."""
    current = epoch_info()["epoch"]
    with bq_lock:
        def known(e):
            return q("SELECT 1 FROM cache WHERE key=? AND (expires IS NULL OR expires>?)", (f"bq:{e}", time.time()))
        missing = [e for e in epochs if e < current and not known(e)]
        if not missing:
            return None
        def retry_later(seconds):
            qmany("REPLACE INTO cache(key,value,expires) VALUES(?,?,?)", [(f"bq:{e}", "0", time.time() + seconds) for e in missing])
        month = today()[:7]
        row = q("SELECT bytes FROM bqusage WHERE month=?", (month,))
        used = row[0][0] if row else 0
        first, last = min(missing), max(missing)
        sql = bq_fee_sql(first, last, epoch_start(first) - 3600, epoch_start(last + 1) + 3600)
        try:
            progress("Block fees: checking the query size")
            dry = bq_request("POST", "/queries", {"query": sql, "useLegacySql": False, "dryRun": True})
            size = int(dry["totalBytesProcessed"])
            if size > BQ_MAX_GB * 1e9 or used + size > BQ_MONTHLY_GB * 1e9:
                retry_later(3600)
                return (f"Exact block fees were not fetched: the query needs {size / 1e9:.0f} GB, over the configured limit. "
                        "Try a shorter date range.")
            # count it before running, so a failure can never lead to unrecorded repeat spending
            q("INSERT INTO bqusage VALUES(?,?) ON CONFLICT(month) DO UPDATE SET bytes=bytes+excluded.bytes", (month, size))
            progress(f"Block fees: BigQuery is scanning {size / 1e9:.1f} GB")
            res = bq_request("POST", "/queries", {"query": sql, "useLegacySql": False, "timeoutMs": 60000,
                                                  "maximumBytesBilled": str(int(BQ_MAX_GB * 1e9))})
            job, rows = res["jobReference"], res.get("rows", [])
            path = f"/queries/{job['jobId']}?location={job.get('location', 'US')}&timeoutMs=60000"
            for _ in range(20):
                if res.get("jobComplete"):
                    break
                res = bq_request("GET", path)
                rows = res.get("rows", [])
            if not res.get("jobComplete"):
                raise RuntimeError("BigQuery job did not finish")
            while res.get("pageToken"):
                res = bq_request("GET", path + "&pageToken=" + res["pageToken"])
                rows += res.get("rows", [])
        except Exception as e:
            print("bigquery:", type(e).__name__, e, flush=True)
            retry_later(900)
            return "Exact block fees are unavailable right now (BigQuery request failed; see the server log)."
        parsed = [(r["f"][0]["v"], int(r["f"][1]["v"]), int(r["f"][2]["v"]), int(r["f"][3]["v"])) for r in rows]
        blocks = {}
        for _, e, _, n in parsed:
            blocks[e] = blocks.get(e, 0) + n
        # an epoch with far fewer blocks than normal is still loading or has holes: do not save it as exact
        complete = [e for e in missing if blocks.get(e, 0) >= 0.9 * SPE_DEFAULT]
        qmany("REPLACE INTO blockfees VALUES(?,?,?)", [(p, e, lamports) for p, e, lamports, _ in parsed if e in complete])
        retry_later(6 * 3600)
        qmany("REPLACE INTO cache(key,value,expires) VALUES(?,?,?)", [(f"bq:{e}", "1", None) for e in complete])
    return None

def exact_block_fees(node, epochs):
    """{epoch: lamports} for epochs saved in full. A validator with no rows in one earned nothing."""
    out = {}
    for e in epochs:
        if q("SELECT 1 FROM cache WHERE key=? AND value='1' AND expires IS NULL", (f"bq:{e}",)):
            row = q("SELECT lamports FROM blockfees WHERE node=? AND epoch=?", (node, e))
            out[e] = row[0][0] if row else 0
    return out

# ---------------------------------------------------------------- reports
def epoch_rows(epochs):
    list(pool.map(epoch_start, {t for e in epochs for t in (e, e + 1)}))   # fetch uncached times side by side
    return [{"epoch": e, "paid": epoch_start(e + 1), "days": (epoch_start(e + 1) - epoch_start(e)) / 86400} for e in epochs]

def mev_pools(vote):
    res = cached(f"pools:{vote}", 900, lambda: kobe(f"validators/{vote}"))
    return {r["epoch"]: r for r in res or []}

def remember(vote, stakes, epoch):
    """Snapshot who delegates now, so accounts that later leave stay listed."""
    qmany("""INSERT INTO members VALUES(?,?,?,?,?,?) ON CONFLICT(vote,account) DO UPDATE SET
             withdrawer=excluded.withdrawer, stake=excluded.stake, last_epoch=excluded.last_epoch""",
          [(vote, s["account"], s["withdrawer"], s["stake"], epoch, epoch) for s in stakes])

def split_epochs(vote, epochs):
    """Saved epochs cost nothing. Of the others only the newest MAX_NEW_EPOCHS are fetched now."""
    done = {int(r[0].rsplit(":", 1)[1]) for r in q("SELECT key FROM cache WHERE key LIKE ?", (f"done:{vote}:%",))}
    new = [e for e in epochs if e not in done]
    return [e for e in epochs if e in done or e in new[:MAX_NEW_EPOCHS]], new[MAX_NEW_EPOCHS:]

def mark_done(vote, epochs):
    final = epoch_info()["epoch"] - 3     # newer epochs can still change
    qmany("REPLACE INTO cache(key,value,expires) VALUES(?,?,?)", [(f"done:{vote}:{e}", "1", None) for e in epochs if e < final])
    qmany("DELETE FROM backfill WHERE vote=? AND epoch=?", [(vote, e) for e in epochs])

def validator_report(v, start_ts, end_ts, progress):
    vote = v["vote"]
    q("REPLACE INTO watch VALUES(?,?)", (vote, time.time()))
    progress("Finding epochs")
    epochs = epochs_paid_between(start_ts, end_ts)
    progress("Listing stake accounts")
    everything = stake_accounts(124, vote)
    stakes = [s for s in everything if s["active"]]
    inactive = {s["account"]: s for s in everything if not s["active"]}
    current = epoch_info()["epoch"]
    remember(vote, stakes, current)
    wanted, pending = split_epochs(vote, epochs)
    if pending:
        qmany("INSERT OR IGNORE INTO backfill VALUES(?,?)", [(vote, e) for e in pending])
    claims, no_claims = claims_for(vote, wanted, progress)
    now = {s["account"]: s for s in stakes}
    owner = {a: c[2] for (a, _), c in claims.items()}
    last_seen = {}
    for a, withdrawer, last in q("SELECT account,withdrawer,last_epoch FROM members WHERE vote=?", (vote,)):
        owner[a], last_seen[a] = withdrawer, last
    for a, e in claims:
        last_seen[a] = max(e, last_seen.get(a, 0))
    owner.update({a: s["withdrawer"] for a, s in now.items()})
    for a, s in inactive.items():       # it earned rewards here up to the epoch it was deactivated
        owner[a] = s["withdrawer"]
        last_seen[a] = max(s["ends"], last_seen.get(a, 0))
    claimed = {}
    for (a, _), c in claims.items():
        claimed[a] = claimed.get(a, 0) + c[0]
    ordered = sorted(owner, key=lambda a: (-now.get(a, {}).get("stake", 0), -claimed.get(a, 0)))
    # accounts that stopped before the date range are listed but cannot have earned anything in it
    idle = {a for a in inactive if epochs and last_seen[a] < min(epochs) and a not in claimed}
    fetch = [a for a in ordered if a not in idle][:MAX_ACCOUNTS]
    covered = set(fetch)
    saved, failed = rewards_for([vote] + fetch, wanted, progress)
    # an account that left keeps only the rewards up to the last epoch it was seen here
    saved = {(a, e): x for (a, e), x in saved.items()
             if e in wanted and (a == vote or a in now or e <= last_seen.get(a, 0))}
    mark_done(vote, [e for e in wanted if e not in failed and e not in no_claims])
    fee_note = bq_fetch(epochs, progress) if BQ_KEY else None
    exact = exact_block_fees(v["node"], epochs) if BQ_KEY else {}
    estimates = priority_fees(vote, v["node"], [e for e in wanted if e not in exact], progress)
    blocks = {**estimates, **exact}
    pools = mev_pools(vote)

    rows = epoch_rows(epochs)
    accounts = {a: {"account": a, "withdrawer": owner[a], "stake": now.get(a, {}).get("stake", 0),
                    "inflation": 0 if a in covered or a in idle else None, "mev": 0, "priority": 0,
                    "status": "active" if a in now else "deactivated" if a in inactive else "departed"} for a in ordered}
    for r in rows:
        e = r["epoch"]
        p = pools.get(e)
        ready = p is not None and (p["mev_rewards"] or e < current - 1)
        r["commissionInflation"] = saved[vote, e][0] if (vote, e) in saved else None
        r["mevPool"] = p["mev_rewards"] if ready else None
        r["commissionMev"] = round(p["mev_rewards"] * p["mev_commission_bps"] / 10000) if ready else None
        r["blockFees"] = blocks.get(e)
        r["blockFeesExact"] = None if e not in blocks else e in exact
        missing = e in pending
        r["pending"] = missing
        r["delegatorInflation"] = None if missing or e in failed else sum(sum(saved.get((a, e), (0, 0))) for a in covered)
        r["delegatorMev"] = None if missing or e in no_claims else 0
    for (a, e), (amount, block) in saved.items():
        if a != vote and a in accounts and e in epochs:
            accounts[a]["inflation"] += amount + block
    for (a, e), (mev, prio, _) in claims.items():
        accounts[a]["mev"] += mev
        accounts[a]["priority"] += prio
        row = rows[epochs.index(e)]
        row["delegatorMev"] = (row["delegatorMev"] or 0) + mev + prio

    delegators = {}
    for a in accounts.values():
        d = delegators.setdefault(a["withdrawer"], {"withdrawer": a["withdrawer"], "accounts": 0, "stake": 0,
                                                    "inflation": None, "mev": 0, "priority": 0})
        d["accounts"] += 1
        for k in ("stake", "mev", "priority"):
            d[k] += a[k]
        if a["inflation"] is not None:
            d["inflation"] = (d["inflation"] or 0) + a["inflation"]
    total = lambda x: (x["inflation"] or 0) + x["mev"] + x["priority"]
    notes = ["Commission columns are what the validator keeps. Delegator columns are what stakers received.",
             ("Block fees are what the validator's identity earned from its blocks (from BigQuery). Values marked ~ are estimates "
              "from sampled blocks, used where BigQuery has no complete data yet.") if BQ_KEY else
             "Block fees marked ~ are estimates from sampled blocks, and only exist for recent epochs."]
    if fee_note:
        notes.append(fee_note)
    if len(ordered) - len(idle) > len(covered):
        share = sum(accounts[a]["stake"] for a in covered) / (sum(a["stake"] for a in accounts.values()) or 1)
        notes.append(f"Inflation was fetched for the {len(covered)} largest of {len(ordered) - len(idle)} stake accounts ({share:.0%} of stake). "
                     "Delegator inflation totals are therefore partial; MEV covers every account.")
    if failed or no_claims:
        notes.append("Some epochs could not be fetched. Search again to fill the gaps.")
    if pending:
        notes.append(f"{len(pending)} older epoch(s) are not saved yet. They are queued and will fill in over time.")
    counts = {"activeAccounts": len(now), "allAccounts": len(accounts),
              "activeDelegators": len({s["withdrawer"] for s in stakes}), "allDelegators": len(delegators)}
    notes.append("Active means still delegated today. The all counts also include deactivated and departed accounts, "
                 "which some dashboards count as delegators; they hold no active stake.")
    notes.append("Departed accounts are ones seen here before that no longer delegate. Accounts that left before this "
                 "service first saw them, and never had an MEV claim, cannot be listed.")
    partial = bool(pending or failed or no_claims or len(ordered) - len(idle) > len(covered))
    return {"type": "validator", "counts": counts, "partial": partial, "estimated": bool(estimates), "asOfEpoch": current, "validator": v, "epochs": rows, "notes": notes,
            "delegators": sorted(delegators.values(), key=lambda x: (-total(x), -x["stake"])),
            "accounts": sorted(accounts.values(), key=lambda x: (-total(x), -x["stake"]))}

def stake_report(address, info, start_ts, end_ts, progress):
    d = info["stake"]["delegation"]
    vote = d["voter"]
    progress("Finding epochs")
    epochs = epochs_paid_between(start_ts, end_ts)
    wanted, pending = split_epochs(vote, epochs)
    claims, no_claims = claims_for(vote, wanted, progress)
    saved, failed = rewards_for([address], wanted, progress)
    rows = epoch_rows(epochs)
    for r in rows:
        e = r["epoch"]
        amount, block = saved.get((address, e), (None, 0))
        mev, prio, _ = claims.get((address, e), (0, 0, None))
        unknown = e in no_claims or e in pending
        r.update(pending=e in pending, inflation=amount, mev=None if unknown else mev,
                 # Jito's share is unknown without its records, but a native block share is still real
                 priority=(block or None) if unknown else prio + block)
    return {"type": "stake", "partial": bool(pending or failed or no_claims), "asOfEpoch": epoch_info()["epoch"], "address": address, "stake": int(d["stake"]), "vote": vote,
            "withdrawer": info["meta"]["authorized"]["withdrawer"], "staker": info["meta"]["authorized"]["staker"],
            "validator": vote_accounts().get(vote), "epochs": rows,
            "notes": ["MEV is what Jito distributed to this stake account for this validator."] +
                     ([f"{len(pending)} older epoch(s) are not fetched yet. Search the validator to queue them."] if pending else [])}

def wallet_report(address, progress):
    progress("Reading wallet")
    balance = rpc("getBalance", [address])["value"]
    sigs = rpc("getSignaturesForAddress", [address, {"limit": 50}])
    try:
        stakes = delegated_accounts(44, address)
    except (RpcError, UserError):
        stakes = None
    return {"type": "wallet", "address": address, "balance": balance, "stakes": stakes,
            "signatures": [{"signature": s["signature"], "time": s["blockTime"], "slot": s["slot"], "ok": s["err"] is None} for s in sigs]}

def transaction_report(sig, progress):
    progress("Reading transaction")
    def load():
        tx = rpc("getTransaction", [sig, {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 1, "commitment": "finalized"}])
        if not tx:
            return None
        meta, msg = tx["meta"], tx["transaction"]["message"]
        keys = [k["pubkey"] for k in msg["accountKeys"]]
        tokens = {}
        for sign, field in ((-1, "preTokenBalances"), (1, "postTokenBalances")):
            for b in meta.get(field) or []:
                k = (b.get("owner") or keys[b["accountIndex"]], b["mint"])
                tokens[k] = tokens.get(k, 0) + sign * decimal.Decimal(b["uiTokenAmount"]["uiAmountString"])
        return {"type": "transaction", "signature": sig, "slot": tx["slot"], "time": tx["blockTime"], "fee": meta["fee"],
                "ok": meta["err"] is None, "error": meta["err"],
                "balances": [{"account": k, "change": meta["postBalances"][i] - meta["preBalances"][i]} for i, k in enumerate(keys)],
                "tokens": [{"owner": o, "mint": m, "change": format(c, "f")} for (o, m), c in tokens.items() if c],
                "instructions": [{"program": i.get("program") or i.get("programId"),
                                  "detail": i.get("parsed") or {"accounts": i.get("accounts"), "data": i.get("data")}}
                                 for i in msg["instructions"]],
                "logs": meta.get("logMessages") or []}
    report = cached(f"tx:{sig}", None, load)
    if not report:
        raise UserError("Transaction not found.")
    return report

def build(query, start_ts, end_ts, progress):
    if len(query) >= 80:
        return transaction_report(query, progress)
    progress("Identifying address")
    votes = vote_accounts()
    match = votes.get(query) or next((v for v in votes.values() if v["node"] == query), None)
    if match:
        return validator_report(match, start_ts, end_ts, progress)
    info = rpc("getAccountInfo", [query, {"encoding": "jsonParsed"}])["value"]
    if info and info["owner"] == STAKE:
        data = info["data"]["parsed"]["info"]
        if not (data.get("stake") or {}).get("delegation"):
            raise UserError("This stake account is not delegated, so it earns no rewards.")
        return stake_report(query, data, start_ts, end_ts, progress)
    if info and info["owner"] == VOTE:
        raise UserError("This vote account is not active or delinquent on the network right now.")
    return wallet_report(query, progress)

# ---------------------------------------------------------------- jobs
jobs, jobs_lock = {}, threading.Lock()
job_pool = ThreadPoolExecutor(2)

def saved_report(query, start, end, span):
    """The saved result for these dates, or else one of the same length starting within a week of them."""
    row = q("""SELECT start,finish,created,body FROM saved WHERE query=? AND span=?
               AND ABS(julianday(start)-julianday(?))<=7
               ORDER BY (start=? AND finish=?) DESC, created DESC LIMIT 1""", (query, span, start, start, end))
    if not row:
        return None
    a, b, created, body = row[0]
    return {"result": json.loads(body), "saved": abs(created), "outdated": created < 0,
            "from": a, "to": b, "exact": (a, b) == (start, end)}

def save_report(query, start, end, span, result):
    q("REPLACE INTO saved(query,start,finish,span,created,body) VALUES(?,?,?,?,?,?)",
      (query, start, end, span, time.time(), json.dumps(result)))
    q("DELETE FROM saved WHERE rowid NOT IN (SELECT rowid FROM saved ORDER BY ABS(created) DESC LIMIT 500)")

lookups = {}

def allow(visitor):
    with jobs_lock:
        recent = [t for t in lookups.get(visitor, []) if t > time.time() - 3600]
        ok = len(recent) < LOOKUPS_PER_HOUR
        if ok:
            recent.append(time.time())
        lookups[visitor] = recent
        if len(lookups) > 10000:
            lookups.clear()
        return ok

def run_job(job, args, key):
    try:
        result = build(*args, lambda m: job.update(message=m))
        save_report(*key, result)
        job.update(result=result, status="done")
    except UserError as e:
        job.update(status="error", message=str(e))
    except RpcError as e:
        job.update(status="error", message=f"The data source returned an error: {e}")
    except Exception as e:                       # keep internals out of the public reply
        print("job failed:", type(e).__name__, e, flush=True)
        job.update(status="error", message="Something went wrong while collecting this data.")
    job["finished"] = time.time()

def search(query, start, end, visitor=""):
    if not BASE58.match(query):
        raise UserError("Enter a Solana address or transaction signature.")
    try:
        day = lambda s: datetime.datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=datetime.timezone.utc)
        a, b = day(start), day(end)
    except ValueError:
        raise UserError("Dates must be YYYY-MM-DD.")
    if not 0 <= (b - a).days <= MAX_DAYS:
        raise UserError(f"Pick a range of up to {MAX_DAYS} days.")
    key = (query, start, end)
    span = (b - a).days
    old = saved_report(query, start, end, span)
    if old and old["exact"] and (READ_ONLY or not old["outdated"] and time.time() - old["saved"] < FRESH_SECONDS):
        return {"status": "done", "result": old["result"], "saved": old["saved"]}
    stale = {k: old[k] for k in ("result", "saved", "from", "to")} if old else {}
    if READ_ONLY:
        if old:
            return {"status": "done", **stale}
        raise UserError("This explorer is showing saved results only, and this search has not been saved.")
    with jobs_lock:
        for k, j in list(jobs.items()):
            if j.get("finished") and time.time() - j["finished"] > (600 if j["status"] == "done" else 15):
                del jobs[k]
        job = jobs.get(key)             # identical searches share one job
    if not job:
        refused = None
        if used_today() >= DAILY_BUDGET:
            refused = "Today's data budget is used up. New lookups resume at 00:00 UTC."
        elif not allow(visitor):
            refused = "You have reached the hourly limit for new lookups. Please try again later."
        with jobs_lock:
            job = jobs.get(key)
            if not job and not refused and sum(1 for j in jobs.values() if not j.get("finished")) >= 20:
                refused = "The explorer is busy. Please try again shortly."
            if not job and not refused:
                job = jobs[key] = {"status": "working", "message": "Queued"}
                job_pool.submit(run_job, job, (query, a.timestamp(), b.timestamp() + 86399), (query, start, end, span))
        if refused:
            if old:
                return {"status": "done", "notice": refused, **stale}
            raise UserError(refused)
    if job["status"] == "done":
        return job.copy()
    if job["status"] == "error" and old:
        return {"status": "done", "notice": job["message"], **stale}
    return {**job.copy(), **stale}

def backfill_some():
    """Fetch a few queued older epochs for one validator."""
    row = q("SELECT vote FROM backfill ORDER BY epoch DESC LIMIT 1")
    if not row:
        return
    vote = row[0][0]
    epochs = [r[0] for r in q("SELECT epoch FROM backfill WHERE vote=? ORDER BY epoch DESC LIMIT 2", (vote,))]
    quiet = lambda m: None
    claims, no_claims = claims_for(vote, epochs, quiet)
    members = q("SELECT account FROM members WHERE vote=? ORDER BY stake DESC", (vote,))
    accounts = list(dict.fromkeys([r[0] for r in members] + [a for a, _ in claims]))[:MAX_ACCOUNTS]
    _, failed = rewards_for([vote] + accounts, epochs, quiet)
    mark_done(vote, [e for e in epochs if e not in failed and e not in no_claims])
    outdate(vote)

def outdate(vote):
    """New epochs are saved, so the next search of this validator should rebuild, not reuse."""
    names = {vote, (vote_accounts().get(vote) or {}).get("node", vote)}
    for name in names:
        q("UPDATE saved SET created=-ABS(created) WHERE query=?", (name,))
    with jobs_lock:
        for key in [k for k, j in jobs.items() if k[0] in names and j.get("finished")]:
            del jobs[key]

def spare_budget():
    return used_today() < DAILY_BUDGET * 0.6      # the rest is kept for visitors

def collector():
    """Every 5 minutes: work through queued epochs. Hourly: save new epochs for searched validators."""
    last_hourly = time.time()
    while True:
        time.sleep(300)
        try:
            if spare_budget():
                backfill_some()
        except Exception as e:
            print("backfill:", type(e).__name__, e, flush=True)
        if time.time() - last_hourly < 3600:
            continue
        last_hourly = time.time()
        q("DELETE FROM cache WHERE expires IS NOT NULL AND expires<?", (time.time(),))
        for (vote,) in q("SELECT vote FROM watch ORDER BY seen DESC LIMIT 50"):
            if not spare_budget():
                break
            try:
                v = vote_accounts().get(vote)
                if not v:
                    continue
                seen = q("SELECT seen FROM watch WHERE vote=?", (vote,))[0][0]
                validator_report(v, time.time() - 4 * 86400, time.time(), lambda m: None)
                q("UPDATE watch SET seen=? WHERE vote=?", (seen, vote))   # collecting is not a visit
                outdate(vote)
            except Exception as e:
                print("collector:", vote, type(e).__name__, e, flush=True)

# ---------------------------------------------------------------- web
class Handler(BaseHTTPRequestHandler):
    def send(self, code, body, kind="application/json"):
        squeeze = len(body) > 2000 and "gzip" in self.headers.get("Accept-Encoding", "")
        if squeeze:
            body = gzip.compress(body, 5)
        self.send_response(code)
        if squeeze:
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Type", kind + "; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlparse(self.path)
        if url.path == "/healthz":
            return self.send(200, b'{"status":"ok"}')
        if url.path == "/":
            with open(os.path.join(HERE, "static", "index.html"), "rb") as f:
                return self.send(200, f.read(), "text/html")
        if url.path != "/api/search":
            return self.send(404, b'{"status":"error","message":"Not found"}')
        p = {k: v[0] for k, v in parse_qs(url.query).items()}
        forwarded = self.headers.get("X-Forwarded-For", "") if TRUST_PROXY else ""
        # Visitors can write their own first X-Forwarded-For entry. CF-Connecting-IP is set by the
        # Cloudflare layer in front of Render; the last entry covers hosts with a single proxy.
        real = self.headers.get("CF-Connecting-IP", "") if TRUST_PROXY else ""
        visitor = real.strip() or forwarded.split(",")[-1].strip() or self.client_address[0]
        try:
            reply = search(p.get("q", "").strip(), p.get("from", ""), p.get("to", ""), visitor)
        except UserError as e:
            reply = {"status": "error", "message": str(e)}
        skip = {"finished"}
        if p.get("have") and reply["status"] != "done":
            skip.add("result")            # the page already shows the saved result
        self.send(200, json.dumps({k: v for k, v in reply.items() if k not in skip}).encode())

    def log_message(self, *args):
        pass

if __name__ == "__main__":
    if not READ_ONLY:
        threading.Thread(target=collector, daemon=True).start()
    host, port = os.environ.get("HOST", "127.0.0.1"), int(os.environ.get("PORT", 8000))
    print(f"SOL Pulse Explorer on http://{host}:{port}", flush=True)
    ThreadingHTTPServer((host, port), Handler).serve_forever()
