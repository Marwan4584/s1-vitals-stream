"""Petit client de l'API REST Flink (localhost:8081) pour s4.sh.

    python outils/flink_rest.py overview
    python outils/flink_rest.py running
    python outils/flink_rest.py state <jid>
    python outils/flink_rest.py vertices <jid>
    python outils/flink_rest.py metrics <jid> <regex>
    python outils/flink_rest.py watermarks <jid>
    python outils/flink_rest.py exceptions <jid>
"""
import datetime as dt
import json
import os
import re
import sys
import urllib.parse
import urllib.request

BASE = os.getenv("FLINK_REST", "http://localhost:8081")
LONG_MIN = -9223372036854775808


def get(path):
    with urllib.request.urlopen(BASE + path, timeout=10) as r:
        return json.loads(r.read().decode())


def fmt_wm(v):
    try:
        v = int(float(v))
    except (TypeError, ValueError):
        return str(v)
    if v <= LONG_MIN + 1000:
        return "AUCUN (Long.MIN_VALUE)"
    try:
        return f"{v} ({dt.datetime.fromtimestamp(v / 1000, dt.timezone.utc):%H:%M:%S} UTC)"
    except (OverflowError, ValueError, OSError):
        return str(v)


def vertices(jid):
    return get(f"/jobs/{jid}")["vertices"]


def main():
    cmd = sys.argv[1]
    if cmd == "overview":
        o = get("/overview")
        print(f"taskmanagers={o['taskmanagers']} slots-total={o['slots-total']} "
              f"slots-available={o['slots-available']} jobs-running={o['jobs-running']}")
    elif cmd == "running":
        for j in get("/jobs/overview")["jobs"]:
            if j["state"] not in ("FINISHED", "CANCELED", "FAILED"):
                print(j["jid"])
    elif cmd == "jobs":
        for j in get("/jobs/overview")["jobs"]:
            print(j["jid"], j["state"], j["name"][:70])
    elif cmd == "state":
        print(get(f"/jobs/{sys.argv[2]}")["state"])
    elif cmd == "vertices":
        for v in vertices(sys.argv[2]):
            print(f"{v['id']} p={v['parallelism']} {v['status']} {v['name'][:110]}")
    elif cmd == "metrics":
        jid, motif = sys.argv[2], re.compile(sys.argv[3])
        for v in vertices(jid):
            noms = [m["id"] for m in get(f"/jobs/{jid}/vertices/{v['id']}/subtasks/metrics")]
            noms = [n for n in noms if motif.search(n)]
            if not noms:
                continue
            q = urllib.parse.urlencode({"get": ",".join(noms), "agg": "sum,max"})
            for m in get(f"/jobs/{jid}/vertices/{v['id']}/subtasks/metrics?{q}"):
                print(f"[{v['name'][:60]}] {m['id']} sum={m.get('sum')} max={m.get('max')}")
    elif cmd == "watermarks":
        jid = sys.argv[2]
        for v in vertices(jid):
            print(f"--- {v['name'][:110]}")
            for i in range(v["parallelism"]):
                base = f"/jobs/{jid}/vertices/{v['id']}/subtasks/{i}/metrics"
                noms = [m["id"] for m in get(base) if "atermark" in m["id"]]
                if not noms:
                    continue
                q = urllib.parse.urlencode({"get": ",".join(noms)})
                for m in get(f"{base}?{q}"):
                    print(f"  sous-tâche {i} {m['id']} = {fmt_wm(m.get('value'))}")
    elif cmd == "exceptions":
        e = get(f"/jobs/{sys.argv[2]}/exceptions")
        entrees = e.get("exceptionHistory", {}).get("entries", [])
        if not entrees and e.get("root-exception"):
            print(e["root-exception"].splitlines()[0])
        for x in entrees[:3]:
            t = dt.datetime.fromtimestamp(x["timestamp"] / 1000)
            print(f"{t:%H:%M:%S} {x['exceptionName']}")
            print("   " + x["stacktrace"].splitlines()[0][:300])
    else:
        sys.exit(f"commande inconnue : {cmd}")


if __name__ == "__main__":
    main()
