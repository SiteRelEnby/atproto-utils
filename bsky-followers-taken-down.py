#!/usr/bin/env python3
"""
bsky-takedowns: enumerate an account's followers, including ones the AppView
no longer shows, and classify each as active / takendown / suspended /
deactivated / deleted.

Follower sources (unioned):
  - AppView app.bsky.graph.getFollowers (visible followers only)
  - Constellation backlink index, app.bsky.graph.follow:subject (should also
    hold follows from accounts the AppView hides)

Status, for every follower the AppView doesn't return:
  - AppView app.bsky.actor.getProfile error (AccountTakedown / AccountDeactivated / not found)
  - the follower's own PDS, com.atproto.sync.getRepoStatus
  - PLC doc (tombstoned DID = deleted), which also gives the last known handle

Output: TSV on stdout (or --out FILE), summary on stderr.

Stdlib only. Python 3.9+.
"""

import argparse
import csv
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

UA = "bsky-takedowns/0.1 (personal follower audit)"
CONSTELLATION = "https://constellation.microcosm.blue"
APPVIEW = "https://public.api.bsky.app"
PLC = "https://plc.directory"
WORKERS = 8


def log(*a):
    print(*a, file=sys.stderr, flush=True)


def req(url, params=None, retries=4):
    """GET JSON. Returns (http_status, body) with body parsed when possible; (None, None) on network failure."""
    if params:
        url += "?" + urllib.parse.urlencode(params, doseq=True)
    for attempt in range(retries):
        r = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
        try:
            with urllib.request.urlopen(r, timeout=30) as resp:
                return resp.status, json.load(resp)
        except urllib.error.HTTPError as e:
            if e.code == 429 or e.code >= 500:
                time.sleep(2 ** attempt * 2)
                continue
            try:
                return e.code, json.load(e)
            except (json.JSONDecodeError, ValueError):
                return e.code, None
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
            time.sleep(2 ** attempt)
    return None, None


def get(url, params=None):
    code, body = req(url, params)
    return body if code == 200 else None


B32 = "234567abcdefghijklmnopqrstuvwxyz"


def tid_time(rkey):
    if not rkey or len(rkey) != 13:
        return None
    n = 0
    for c in rkey:
        i = B32.find(c)
        if i < 0:
            return None
        n = n * 32 + i
    try:
        return datetime.fromtimestamp((n >> 10) / 1e6, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


# --- follower enumeration ----------------------------------------------------

def appview_followers(did):
    out, cursor = {}, None
    while True:
        p = {"actor": did, "limit": 100}
        if cursor:
            p["cursor"] = cursor
        page = get(f"{APPVIEW}/xrpc/app.bsky.graph.getFollowers", p)
        if not page:
            log("  warning: getFollowers page failed, AppView list may be incomplete")
            break
        for f in page.get("followers", []):
            out[f["did"]] = f.get("handle")
        cursor = page.get("cursor")
        if not cursor or not page.get("followers"):
            return out
        if len(out) % 1000 < 100:
            log(f"  ...{len(out)}")
    return out


def constellation_followers(did):
    out, cursor = {}, None
    while True:
        p = {"subject": did, "source": "app.bsky.graph.follow:subject", "limit": 100}
        if cursor:
            p["cursor"] = cursor
        page = get(f"{CONSTELLATION}/xrpc/blue.microcosm.links.getBacklinks", p)
        if page is None:
            log("  warning: constellation page failed, index list may be incomplete")
            break
        for rec in page.get("records", []):
            t = tid_time(rec.get("rkey"))
            prev = out.get(rec["did"])
            if rec["did"] not in out or (t and prev and t < prev):
                out[rec["did"]] = t
        cursor = page.get("cursor")
        if not cursor:
            return out
        if len(out) % 1000 < 100:
            log(f"  ...{len(out)}")
    return out


# --- status checks -----------------------------------------------------------

def visible_profiles(dids):
    """getProfiles silently omits hidden accounts. Returns (did->handle for visible, set of dids whose batch failed)."""
    found, failed = {}, set()
    batches = [dids[i:i + 25] for i in range(0, len(dids), 25)]

    def one(b):
        return b, get(f"{APPVIEW}/xrpc/app.bsky.actor.getProfiles", {"actors": b})

    with ThreadPoolExecutor(WORKERS) as ex:
        for b, r in ex.map(one, batches):
            if r is None:
                failed.update(b)
            else:
                for p in r.get("profiles", []):
                    found[p["did"]] = p.get("handle")
    return found, failed


def did_doc(did):
    if did.startswith("did:plc:"):
        code, body = req(f"{PLC}/{did}")
        if code == 410:
            return "tombstoned"
        return body if code == 200 else None
    if did.startswith("did:web:"):
        return get(f"https://{did[8:]}/.well-known/did.json")
    return None


def appview_reason(did):
    code, body = req(f"{APPVIEW}/xrpc/app.bsky.actor.getProfile", {"actor": did})
    if code == 200:
        return "visible"
    if code is None:
        return "error"
    err = (body or {}).get("error") or ""
    msg = ((body or {}).get("message") or "").lower()
    if err == "AccountTakedown" or "suspended" in msg or "takedown" in msg:
        return "takendown"
    if err == "AccountDeactivated" or "deactivated" in msg:
        return "deactivated"
    if "not found" in msg:
        return "not-found"
    return f"{code}:{err or msg[:40]}"


def classify(did):
    doc = did_doc(did)
    handle, pds = "", None
    if doc == "tombstoned":
        return {"status": "deleted", "handle": "", "appview": "", "pds": "plc-tombstone"}
    for aka in (doc or {}).get("alsoKnownAs", []):
        if aka.startswith("at://"):
            handle = aka[5:]
            break
    for s in (doc or {}).get("service", []):
        if s.get("id", "").endswith("#atproto_pds"):
            pds = s.get("serviceEndpoint")
            break

    av = appview_reason(did)

    if pds:
        code, body = req(f"{pds}/xrpc/com.atproto.sync.getRepoStatus", {"did": did})
        if code == 200:
            ps = "active" if body.get("active") else (body.get("status") or "inactive")
        elif code is None:
            ps = "unreachable"
        else:
            ps = (body or {}).get("error") or f"http-{code}"
    else:
        ps = "no-pds" if doc else "no-did-doc"

    # Final verdict: any takedown signal wins, then suspension, then deactivation, then deletion.
    if av == "takendown" or ps == "takendown":
        status = "takendown"
    elif ps == "suspended":
        status = "suspended"
    elif av == "deactivated" or ps == "deactivated":
        status = "deactivated"
    elif ps in ("deleted", "RepoNotFound") or av == "not-found":
        status = "deleted"
    elif av == "visible":
        status = "active"  # raced back into visibility, or getProfiles batch glitch
    else:
        status = "unknown"
    return {"status": status, "handle": handle, "appview": av, "pds": ps}


# --- main --------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("actor", help="handle or DID")
    ap.add_argument("--only-gone", action="store_true", help="only output followers that aren't active")
    ap.add_argument("--out", metavar="FILE", help="write TSV here instead of stdout")
    args = ap.parse_args()

    actor = args.actor.lstrip("@")
    if actor.startswith("did:"):
        did = actor
    else:
        r = get(f"{APPVIEW}/xrpc/com.atproto.identity.resolveHandle", {"handle": actor})
        if not r:
            sys.exit(f"couldn't resolve {actor}")
        did = r["did"]
    prof = get(f"{APPVIEW}/xrpc/app.bsky.actor.getProfile", {"actor": did}) or {}
    log(f"{actor} ({did}): AppView followersCount = {prof.get('followersCount', '?')}")

    log("enumerating followers via AppView...")
    av = appview_followers(did)
    log(f"  {len(av)}")
    log("enumerating followers via Constellation...")
    cn = constellation_followers(did)
    log(f"  {len(cn)}")

    all_dids = sorted(set(av) | set(cn))
    log(f"union: {len(all_dids)} ({len(set(cn) - set(av))} only in Constellation, "
        f"{len(set(av) - set(cn))} only in AppView)")

    log("checking visibility...")
    visible, failed = visible_profiles(all_dids)
    hidden = [d for d in all_dids if d not in visible]
    log(f"  {len(visible)} visible, {len(hidden)} hidden ({len(failed)} of those from failed batches); classifying hidden...")

    results = {d: {"status": "active", "handle": h or av.get(d, ""), "appview": "visible", "pds": ""}
               for d, h in visible.items()}
    with ThreadPoolExecutor(WORKERS) as ex:
        for i, (d, res) in enumerate(zip(hidden, ex.map(classify, hidden)), 1):
            results[d] = res
            if i % 250 == 0:
                log(f"  ...{i}/{len(hidden)}")

    counts = Counter(r["status"] for r in results.values())
    total = len(results)
    log("\nsummary:")
    for s, n in counts.most_common():
        log(f"  {s:12s} {n:6d}  {100 * n / max(total, 1):5.1f}%")
    fc = prof.get("followersCount")
    if isinstance(fc, int) and fc:
        log(f"  takendown as % of AppView followersCount ({fc}): {100 * counts['takendown'] / fc:.1f}%")

    order = {"takendown": 0, "suspended": 1, "deactivated": 2, "deleted": 3, "unknown": 4, "active": 5}
    rows = sorted(results.items(), key=lambda kv: (order.get(kv[1]["status"], 9), kv[1]["handle"] or kv[0]))
    fh = open(args.out, "w", newline="") if args.out else sys.stdout
    w = csv.writer(fh, delimiter="\t", lineterminator="\n")
    w.writerow(["status", "did", "handle", "followed_at", "appview", "pds", "source"])
    for d, r in rows:
        if args.only_gone and r["status"] == "active":
            continue
        t = cn.get(d)
        src = "both" if d in av and d in cn else ("appview" if d in av else "constellation")
        w.writerow([r["status"], d, r["handle"], t.isoformat(timespec="seconds") if t else "",
                    r["appview"], r["pds"], src])
    if args.out:
        fh.close()
        log(f"wrote {args.out}")


if __name__ == "__main__":
    main()
