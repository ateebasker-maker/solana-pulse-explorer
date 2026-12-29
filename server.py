#!/usr/bin/env python3
"""SOL Pulse Explorer backend: collects Solana data, saves it in SQLite, serves the website.
Standard library only.  Run: python3 server.py   then open http://localhost:8000
Settings (environment variables, all optional):
  PORT=8000  HOST=127.0.0.1  DB=sol.db
  RPC_URL   server-side RPC (a paid one makes it much faster; visitors never see it)
  RPS=4     requests per second sent to the RPC
  MAX_REWARD_ACCOUNTS=320   largest stake accounts to fetch inflation rewards for, per validator
  BLOCK_SAMPLES=8           blocks read per epoch to estimate the validator's priority fees
"""
import gzip, json, os, re, sqlite3, threading, time, datetime, urllib.request, urllib.error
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
BASE58 = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,90}$")

class UserError(Exception):
    """A message that is safe to show to visitors."""

# ---------------------------------------------------------------- storage
db = sqlite3.connect(os.environ.get("DB", os.path.join(HERE, "sol.db")), check_same_thread=False)
db_lock = threading.Lock()
db.executescript("""
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS cache(key TEXT PRIMARY KEY, value TEXT, expires REAL);
CREATE TABLE IF NOT EXISTS rewards(account TEXT, epoch INT, amount INT, block INT, PRIMARY KEY(account,epoch));
CREATE TABLE IF NOT EXISTS claims(vote TEXT, epoch INT, account TEXT, withdrawer TEXT, mev INT, prio INT, PRIMARY KEY(vote,epoch,account));
CREATE TABLE IF NOT EXISTS priority(vote TEXT, epoch INT, lamports INT, PRIMARY KEY(vote,epoch));
CREATE TABLE IF NOT EXISTS watch(vote TEXT PRIMARY KEY, seen REAL);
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
        q("REPLACE INTO cache VALUES(?,?,?)", (key, json.dumps(value), None if ttl is None else time.time() + ttl))
    return value

# ---------------------------------------------------------------- upstream
pace_lock, next_slot = threading.Lock(), [0.0]

def pace():
    with pace_lock:
        now = time.time()
        at = max(now, next_slot[0])
        next_slot[0] = at + 1 / RPS
    time.sleep(max(0, at - now))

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
        block = rpc("getBlocksWithLimit", [epoch * SPE_DEFAULT, 1])[0]
        return rpc("getBlockTime", [block])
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

def delegated_accounts(offset, key):
    """Stake accounts matching one pubkey at a byte offset (124 = voter, 44 = withdraw authority)."""
    def load():
        rows = rpc("getProgramAccounts", [STAKE, {"encoding": "jsonParsed", "filters": [
            {"dataSize": 200}, {"memcmp": {"offset": offset, "bytes": key}}]}])
        current, out = epoch_info()["epoch"], []
        for a in rows:
            info = a["account"]["data"]["parsed"]["info"]
            d = (info.get("stake") or {}).get("delegation")
            if d and (d["deactivationEpoch"] == U64_MAX or int(d["deactivationEpoch"]) >= current):
                out.append({"account": a["pubkey"], "withdrawer": info["meta"]["authorized"]["withdrawer"],
                            "voter": d["voter"], "stake": int(d["stake"])})
        return sorted(out, key=lambda x: -x["stake"])
    return cached(f"stakes:{offset}:{key}", 900, load)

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
        q("REPLACE INTO cache VALUES(?,?,?)", (f"claims:{vote}:{e}", "1", None if final else time.time() + 1800))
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

# ---------------------------------------------------------------- reports
def epoch_rows(epochs):
    return [{"epoch": e, "paid": epoch_start(e + 1), "days": (epoch_start(e + 1) - epoch_start(e)) / 86400} for e in epochs]

def mev_pools(vote):
    res = cached(f"pools:{vote}", 900, lambda: kobe(f"validators/{vote}"))
    return {r["epoch"]: r for r in res or []}

def validator_report(v, start_ts, end_ts, progress):
    vote = v["vote"]
    q("REPLACE INTO watch VALUES(?,?)", (vote, time.time()))
    progress("Finding epochs")
    epochs = epochs_paid_between(start_ts, end_ts)
    progress("Listing stake accounts")
    stakes = delegated_accounts(124, vote)
    claims, no_claims = claims_for(vote, epochs, progress)
    now = {s["account"]: s for s in stakes}
    owner = {a: c[2] for (a, _), c in claims.items()}
    owner.update({a: s["withdrawer"] for a, s in now.items()})
    claimed = {}
    for (a, _), c in claims.items():
        claimed[a] = claimed.get(a, 0) + c[0]
    ordered = sorted(owner, key=lambda a: (-now.get(a, {}).get("stake", 0), -claimed.get(a, 0)))
    covered = set(ordered[:MAX_ACCOUNTS])
    saved, failed = rewards_for([vote] + ordered[:MAX_ACCOUNTS], epochs, progress)
    blocks = priority_fees(vote, v["node"], epochs, progress)
    pools = mev_pools(vote)
    current = epoch_info()["epoch"]

    rows = epoch_rows(epochs)
    accounts = {a: {"account": a, "withdrawer": owner[a], "stake": now.get(a, {}).get("stake", 0),
                    "inflation": 0 if a in covered else None, "mev": 0, "priority": 0} for a in ordered}
    for r in rows:
        e = r["epoch"]
        p = pools.get(e)
        ready = p is not None and (p["mev_rewards"] or e < current - 1)
        r["commissionInflation"] = saved[vote, e][0] if (vote, e) in saved else None
        r["mevPool"] = p["mev_rewards"] if ready else None
        r["commissionMev"] = round(p["mev_rewards"] * p["mev_commission_bps"] / 10000) if ready else None
        r["blockFees"] = blocks.get(e)
        r["delegatorInflation"] = None if e in failed else sum(sum(saved.get((a, e), (0, 0))) for a in covered)
        r["delegatorMev"] = None if e in no_claims else 0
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
             "Block fees are an estimate from sampled blocks, and only exist for epochs collected while the network still served their schedule."]
    if len(ordered) > len(covered):
        share = sum(accounts[a]["stake"] for a in covered) / (sum(a["stake"] for a in accounts.values()) or 1)
        notes.append(f"Inflation was fetched for the {len(covered)} largest of {len(ordered)} stake accounts ({share:.0%} of stake). "
                     "Delegator inflation totals are therefore partial; MEV covers every account.")
    if failed or no_claims:
        notes.append("Some epochs could not be fetched. Search again to fill the gaps.")
    return {"type": "validator", "partial": len(ordered) > len(covered), "validator": v, "epochs": rows, "notes": notes,
            "delegators": sorted(delegators.values(), key=lambda x: (-total(x), -x["stake"])),
            "accounts": sorted(accounts.values(), key=lambda x: (-total(x), -x["stake"]))}

def stake_report(address, info, start_ts, end_ts, progress):
    d = info["stake"]["delegation"]
    vote = d["voter"]
    progress("Finding epochs")
    epochs = epochs_paid_between(start_ts, end_ts)
    claims, no_claims = claims_for(vote, epochs, progress)
    saved, failed = rewards_for([address], epochs, progress)
    rows = epoch_rows(epochs)
    for r in rows:
        e = r["epoch"]
        amount, block = saved.get((address, e), (None, 0))
        mev, prio, _ = claims.get((address, e), (0, 0, None))
        r.update(inflation=amount, mev=None if e in no_claims else mev,
                 priority=None if e in no_claims else prio + block)
    return {"type": "stake", "address": address, "stake": int(d["stake"]), "vote": vote,
            "withdrawer": info["meta"]["authorized"]["withdrawer"], "staker": info["meta"]["authorized"]["staker"],
            "validator": vote_accounts().get(vote), "epochs": rows,
            "notes": ["MEV is what Jito distributed to this stake account for this validator."]}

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
                tokens[k] = tokens.get(k, 0) + sign * float(b["uiTokenAmount"]["uiAmountString"])
        return {"type": "transaction", "signature": sig, "slot": tx["slot"], "time": tx["blockTime"], "fee": meta["fee"],
                "ok": meta["err"] is None, "error": meta["err"],
                "balances": [{"account": k, "change": meta["postBalances"][i] - meta["preBalances"][i]} for i, k in enumerate(keys)],
                "tokens": [{"owner": o, "mint": m, "change": c} for (o, m), c in tokens.items() if c],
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

def run_job(job, args):
    try:
        job.update(result=build(*args, lambda m: job.update(message=m)), status="done")
    except UserError as e:
        job.update(status="error", message=str(e))
    except RpcError as e:
        job.update(status="error", message=f"The data source returned an error: {e}")
    except Exception as e:                       # keep internals out of the public reply
        print("job failed:", type(e).__name__, e, flush=True)
        job.update(status="error", message="Something went wrong while collecting this data.")
    job["finished"] = time.time()

def search(query, start, end):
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
    with jobs_lock:
        for k, j in list(jobs.items()):
            if j.get("finished") and time.time() - j["finished"] > (600 if j["status"] == "done" else 15):
                del jobs[k]
        job = jobs.get(key)
        if not job:
            if sum(1 for j in jobs.values() if not j.get("finished")) >= 20:
                raise UserError("The explorer is busy. Please try again shortly.")
            job = jobs[key] = {"status": "working", "message": "Queued"}
            job_pool.submit(run_job, job, (query, a.timestamp(), b.timestamp() + 86399))
    return job

def collector():
    """Hourly: save new epochs for every validator visitors have looked up (the newest 50)."""
    while True:
        time.sleep(3600)
        for (vote,) in q("SELECT vote FROM watch ORDER BY seen DESC LIMIT 50"):
            try:
                v = vote_accounts().get(vote)
                if not v:
                    continue
                seen = q("SELECT seen FROM watch WHERE vote=?", (vote,))[0][0]
                validator_report(v, time.time() - 4 * 86400, time.time(), lambda m: None)
                q("UPDATE watch SET seen=? WHERE vote=?", (seen, vote))   # collecting is not a visit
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
        if url.path == "/":
            with open(os.path.join(HERE, "static", "index.html"), "rb") as f:
                return self.send(200, f.read(), "text/html")
        if url.path != "/api/search":
            return self.send(404, b'{"status":"error","message":"Not found"}')
        p = {k: v[0] for k, v in parse_qs(url.query).items()}
        try:
            reply = search(p.get("q", "").strip(), p.get("from", ""), p.get("to", ""))
        except UserError as e:
            reply = {"status": "error", "message": str(e)}
        self.send(200, json.dumps({k: v for k, v in reply.items() if k != "finished"}).encode())

    def log_message(self, *args):
        pass

if __name__ == "__main__":
    threading.Thread(target=collector, daemon=True).start()
    host, port = os.environ.get("HOST", "127.0.0.1"), int(os.environ.get("PORT", 8000))
    print(f"SOL Pulse Explorer on http://{host}:{port}", flush=True)
    ThreadingHTTPServer((host, port), Handler).serve_forever()
