"""Analyse des sorties brutes de s4.sh (logs du TaskManager et console consumer).

Les lignes des tables 'print' ressemblent à :
  2026-12-11T14:00:00.123456789Z FEN1:1> +I[P001, 2026-12-11T14:00, 2026-12-11T14:01, 20, 85.3, 112.0, 1765...]

    python outils/analyse_s4.py lecture   <fichier>
    python outils/analyse_s4.py ecart     <fichier> [apres_ms]
    python outils/analyse_s4.py fenetres  <fichier> <ident> [t0_ms]
    python outils/analyse_s4.py patient   <fichier> <ident> <patient> <seuil> <t_inj_ms>
    python outils/analyse_s4.py alertes   <fichier> [patient]
"""
import collections
import datetime as dt
import json
import re
import statistics as st
import sys

LIGNE = re.compile(r"^(\S+Z)\s+(\w+)(?::(\d+))?>\s+\+I\[(.*)\]\s*$")


def ts_ms(iso):
    # 2026-12-11T14:00:00.123456789Z -> ms epoch
    base, _, frac = iso.rstrip("Z").partition(".")
    t = dt.datetime.strptime(base, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=dt.timezone.utc)
    return int(t.timestamp() * 1000) + int((frac + "000")[:3])


def heure(ms):
    return dt.datetime.fromtimestamp(ms / 1000).strftime("%H:%M:%S")


def lire(fichier, ident=None):
    out = []
    for l in open(fichier, errors="replace"):
        m = LIGNE.match(l.strip())
        if m and (ident is None or m.group(2) == ident):
            out.append((ts_ms(m.group(1)), int(m.group(3) or 0), [c.strip() for c in m.group(4).split(",")]))
    return out


def lecture(f):
    lignes = lire(f, "LEC")
    parts = collections.defaultdict(set)
    for _, _, c in lignes:
        parts[int(c[1])].add(c[0])
    print(f"lignes={len(lignes)} partitions_distinctes={len(parts)}")
    for p in range(6):
        print(f"  partition {p} : {sorted(parts[p]) if p in parts else 'JAMAIS OBSERVÉE'}")


def ecart(f, apres=None):
    lignes = lire(f, "ECART")
    def bilan(sel, titre):
        if not sel:
            print(f"{titre} : aucune ligne"); return
        bus = collections.Counter(int(c[1]) for _, _, c in sel)
        tr = collections.Counter(int(c[2]) for _, _, c in sel)
        print(f"{titre} : lignes={len(sel)} ecart_bus_s={dict(bus.most_common())} "
              f"ecart_traitement_s={dict(tr.most_common())} max_traitement={max(tr)}")
    bilan([x for x in lignes if apres is None or x[0] < apres], "avant coupure")
    if apres:
        post = [x for x in lignes if x[0] >= apres]
        bilan(post, "après redémarrage")
        print("  20 premières lignes après redémarrage :",
              [(heure(t), c[0], c[2]) for t, _, c in post[:20]])


def vagues(lignes, ecart_ms=3000):
    vs = []
    for x in lignes:
        if vs and x[0] - vs[-1][-1][0] <= ecart_ms:
            vs[-1].append(x)
        else:
            vs.append([x])
    return vs


def fenetres(f, ident, t0=None):
    lignes = lire(f, ident)
    print(f"[{ident}] lignes={len(lignes)}")
    if not lignes:
        return
    if t0:
        print(f"délai t0 -> première ligne = {(lignes[0][0] - t0) / 1000:.1f} s")
    vs = vagues(lignes)
    deb = [v[0][0] for v in vs]
    inter = [(b - a) / 1000 for a, b in zip(deb, deb[1:])]
    print(f"vagues={len(vs)} intervalle_median={st.median(inter) if inter else '-'} s "
          f"intervalles={[round(i, 1) for i in inter[:15]]}")
    print(f"lignes_par_vague={[len(v) for v in vs]}")
    for i, v in enumerate(vs[:2] + vs[-1:]):
        print(f"  vague {heure(v[0][0])} : patients={sorted(c[0] for _, _, c in v)}")
    moy = [float(c[4]) for _, _, c in lignes]
    mx = [float(c[5]) for _, _, c in lignes]
    print(f"hr_moyen min={min(moy)} max={max(moy)} | hr_max max={max(mx)}")
    nb_premieres = [int(c[3]) for v in vs[:2] for _, _, c in v]
    nb_completes = [int(c[3]) for v in vs[6:] for _, _, c in v]
    print(f"nb_releves premières vagues={nb_premieres}")
    if nb_completes:
        print(f"nb_releves fenêtres complètes : médiane={st.median(nb_completes)} "
              f"min={min(nb_completes)} max={max(nb_completes)}")
    lat = [x[0] - int(x[2][6]) for x in lignes]
    print(f"émission - dernier_event_ms : médiane={st.median(lat)} ms min={min(lat)} max={max(lat)}")


def patient(f, ident, pid, seuil, t_inj):
    lignes = [x for x in lire(f, ident) if x[2][0] == pid]
    avant = [x for x in lignes if x[0] < t_inj]
    apres = [x for x in lignes if x[0] >= t_inj]
    if avant:
        print(f"{pid} dernière fenêtre avant injection : hr_moyen={avant[-1][2][4]} nb={avant[-1][2][3]}")
    if apres:
        pic = max(apres, key=lambda x: float(x[2][4]))
        print(f"{pid} pic après injection : hr_moyen={pic[2][4]} nb={pic[2][3]} à {heure(pic[0])}")
        print("  série :", [(heure(t), c[4], c[3]) for t, _, c in apres[:30]])
        haut = [x for x in apres if float(x[2][4]) > seuil]
        if haut:
            print(f"première fenêtre > {seuil} : {(haut[0][0] - t_inj) / 1000:.1f} s après l'injection "
                  f"(hr_moyen={haut[0][2][4]})")
        else:
            print(f"aucune fenêtre > {seuil}")


def alertes(f, pid=None):
    al = []
    for l in open(f, errors="replace"):
        m = re.search(r"CreateTime:(\d+)", l)
        if not m or "{" not in l:
            continue
        p = re.search(r"Partition:(\d+)", l)
        avant, _, corps = l.partition("{")
        cle = avant.rstrip("\t ").split("\t")[-1]
        try:
            v = json.loads("{" + corps)
        except json.JSONDecodeError:
            continue
        al.append((int(m.group(1)), int(p.group(1)) if p else None, cle, v))
    print(f"alertes={len(al)}")
    parts = collections.defaultdict(set)
    for _, p, k, _ in al:
        parts[k].add(p)
    print("clé -> partitions :", {k: sorted(v) for k, v in parts.items()})
    print("sévérités :", dict(collections.Counter(v["severite"] for *_, v in al)))
    if al:
        print("exemple :", al[0][2], json.dumps(al[0][3], ensure_ascii=False))
    if pid:
        mine = [a for a in al if a[2] == pid]
        print(f"alertes {pid} = {len(mine)}")
        for i in (0, 9):
            if len(mine) > i:
                ct, _, _, v = mine[i]
                print(f"  alerte n°{i + 1} : CreateTime={ct} dernier_event_ms={v['dernier_event_ms']} "
                      f"traitement={ct - v['dernier_event_ms']} ms hr_moyen={v['hr_moyen']} "
                      f"nb={v['nb_releves']} sev={v['severite']} fenêtre={v['window_start']}->{v['window_end']}")


if __name__ == "__main__":
    a = sys.argv
    if a[1] == "lecture":
        lecture(a[2])
    elif a[1] == "ecart":
        ecart(a[2], int(a[3]) if len(a) > 3 else None)
    elif a[1] == "fenetres":
        fenetres(a[2], a[3], int(a[4]) if len(a) > 4 else None)
    elif a[1] == "patient":
        patient(a[2], a[3], a[4], float(a[5]), int(a[6]))
    elif a[1] == "alertes":
        alertes(a[2], a[3] if len(a) > 3 else None)
