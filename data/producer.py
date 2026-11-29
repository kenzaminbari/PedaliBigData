#!/usr/bin/env python3
"""
producer.py - Generateur de remplacement pour le projet Pedali.ma

Usage :
  python3 producer.py --mode file  --n 50000            -> trips_history.jsonl
  python3 producer.py --mode kafka --rate 20            -> topic Kafka "trips"
  python3 producer.py --mode stations                   -> (re)genere stations.json

Si stations.json est absent ou vide, il est genere automatiquement
(400 stations, un objet JSON par ligne = JSON Lines).

Cas simules : ~5 % d'evenements en retard (jusqu'a 15 min), ~2 % de doublons
(meme trip_id et meme status), flux pendulaires, station qui se vide,
boucle touristique A->B->C->A a Marrakech, vehicule qui accumule les pannes.
Compatible Python 3.8+.
"""
import argparse
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone

UTC = timezone.utc
HERE = os.path.dirname(os.path.abspath(__file__))

# --------------------------------------------------------------------------
# Referentiel stations
# --------------------------------------------------------------------------
CITY_CFG = {
    "Casablanca": dict(code="CAS", n=140, lat=33.5731, lon=-7.5898, districts=[
        "Maarif", "Anfa", "Ain Diab", "Sidi Maarouf", "Hay Hassani", "Ain Sebaa",
        "Derb Sultan", "Oulfa", "Bouskoura", "Californie", "Racine", "Gauthier"]),
    "Rabat": dict(code="RAB", n=90, lat=34.0209, lon=-6.8416, districts=[
        "Agdal", "Hassan", "Souissi", "Hay Riad", "Ocean", "Yacoub El Mansour",
        "Akkari", "Takaddoum", "Orangers"]),
    "Marrakech": dict(code="MAR", n=100, lat=31.6295, lon=-7.9811, districts=[
        "Gueliz", "Medina", "Hivernage", "Palmeraie", "Targa", "Mhamid",
        "Daoudiate", "Massira", "Semlalia"]),
    "Tanger": dict(code="TAN", n=70, lat=35.7595, lon=-5.8340, districts=[
        "Centre-ville", "Malabata", "Marshan", "Boukhalef", "Iberia",
        "Achakar", "Charf", "Mesnana"]),
}
ZONES = ["residentiel", "centre_affaires", "universite", "gare", "plage", "tourisme"]
ZONE_W = {
    "default": [40, 16, 10, 4, 12, 18],
    "Marrakech": [38, 16, 10, 4, 0, 32],
}
ZONE_LABEL = {"residentiel": "Residence", "centre_affaires": "Business",
              "universite": "Campus", "gare": "Gare", "plage": "Plage",
              "tourisme": "Tourisme"}


def build_stations(seed=42):
    rng = random.Random(seed)
    stations = []
    for city, cfg in CITY_CFG.items():
        weights = ZONE_W.get(city, ZONE_W["default"])
        for i in range(1, cfg["n"] + 1):
            if i == 1:
                zone = "gare"                      # gare principale de la ville
            elif city == "Marrakech" and i in (2, 3, 4):
                zone = "tourisme"                  # sert a la boucle touristique
            else:
                zone = rng.choices(ZONES, weights)[0]
            district = rng.choice(cfg["districts"])
            cap = rng.randint(30, 50) if zone == "gare" else rng.randint(10, 30)
            stations.append({
                "station_id": "S-%s-%03d" % (cfg["code"], i),
                "name": "%s %s %d" % (ZONE_LABEL[zone], district, i),
                "city": city,
                "district": district,
                "zone_type": zone,
                "capacity": cap,
                "latitude": round(cfg["lat"] + rng.gauss(0, 0.025), 6),
                "longitude": round(cfg["lon"] + rng.gauss(0, 0.025), 6),
            })
    return stations


def ensure_stations(path, force=False):
    if force or (not os.path.exists(path)) or os.path.getsize(path) == 0:
        st = build_stations()
        with open(path, "w", encoding="utf-8") as f:
            for s in st:
                f.write(json.dumps(s, ensure_ascii=False) + "\n")
        print("stations.json genere : %d stations -> %s" % (len(st), path))
        return st
    with open(path, encoding="utf-8") as f:
        return [json.loads(l) for l in f if l.strip()]


# --------------------------------------------------------------------------
# Generation des trajets
# --------------------------------------------------------------------------
SPEED = {"BIKE": 12.0, "EBIKE": 17.0, "SCOOTER": 15.0}       # km/h
RATE = {"BIKE": 0.5, "EBIKE": 0.9, "SCOOTER": 1.1}           # MAD/min
CODE = {"BIKE": "BK", "EBIKE": "EB", "SCOOTER": "SC"}
FAULTY_VEHICLE = "V-EB-0666"


def iso(ts):
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


class TripGen:
    def __init__(self, stations, rng, tid_start=1):
        self.rng = rng
        self.tid = tid_start
        self.by_city = {}
        self.by_zone = {}
        for s in stations:
            self.by_city.setdefault(s["city"], []).append(s["station_id"])
            self.by_zone.setdefault(s["city"], {}).setdefault(
                s["zone_type"], []).append(s["station_id"])
        self.cities = list(self.by_city)
        self.city_w = [len(self.by_city[c]) for c in self.cities]
        # station qui se vide : 1re station residentielle de Casablanca
        self.drain = self.by_zone["Casablanca"]["residentiel"][0]
        # boucle touristique a Marrakech
        self.loop = self.by_zone["Marrakech"]["tourisme"][:3]

    def _end(self, city, start):
        """Choisit une station d'arrivee (jamais la station qui se vide)."""
        r = self.rng
        for _ in range(20):
            e = r.choice(self.by_city[city])
            if e != self.drain:
                return e
        return start

    def new_trip(self, city, start, end, user=None, vehicle=None, force=None):
        r = self.rng
        self.tid += 1
        if vehicle:
            vt, vid = "EBIKE", vehicle
        else:
            vt = r.choices(["BIKE", "EBIKE", "SCOOTER"], [40, 40, 20])[0]
            vid = "V-%s-%04d" % (CODE[vt], r.randint(1, 1500))
        dur = int(min(3600, max(120, r.gauss(1100, 500))))
        dist = round(SPEED[vt] * dur / 3600.0 * r.uniform(0.7, 1.1), 2)
        price = round(3.0 + RATE[vt] * dur / 60.0, 2)
        bat = None if vt == "BIKE" else r.randint(10, 100)
        if force == "fault":
            plan = ["RESERVED", "UNLOCKED", "FAULT_REPORTED"]
        elif force == "ended":
            plan = ["RESERVED", "UNLOCKED", "ENDED"]
        else:
            x = r.random()
            if x < 0.06:
                plan = ["RESERVED", "CANCELLED"]
            elif x < 0.09:
                plan = ["RESERVED", "UNLOCKED", "FAULT_REPORTED"]
            else:
                plan = ["RESERVED", "UNLOCKED", "ENDED"]
        return {
            "trip_id": "T-%08d" % self.tid,
            "user_id": user or "U-%05d" % r.randint(20000, 24999),
            "vehicle_id": vid, "vehicle_type": vt,
            "start": start, "end": end, "city": city,
            "dur": dur, "dist": dist, "price": price, "bat": bat, "plan": plan,
        }

    def next_trips(self, hour):
        """Retourne une liste de trajets (plusieurs si boucle touristique)."""
        r = self.rng
        x = r.random()
        if x < 0.04:                                   # station qui se vide
            return [self.new_trip("Casablanca", self.drain,
                                  self._end("Casablanca", self.drain))]
        if x < 0.06:                                   # boucle A->B->C->A
            u = "U-%05d" % r.randint(20000, 24999)
            a, b, c = self.loop
            return [self.new_trip("Marrakech", a, b, user=u, force="ended"),
                    self.new_trip("Marrakech", b, c, user=u, force="ended"),
                    self.new_trip("Marrakech", c, a, user=u, force="ended")]
        if x < 0.08:                                   # vehicule en panne
            s = r.choice(self.by_city["Rabat"])
            return [self.new_trip("Rabat", s, s, vehicle=FAULTY_VEHICLE,
                                  force="fault")]
        city = r.choices(self.cities, self.city_w)[0]
        zs = self.by_zone[city]
        res, biz = zs.get("residentiel"), zs.get("centre_affaires")
        if 7 <= hour <= 9 and res and biz and r.random() < 0.6:
            start, end = r.choice(res), r.choice(biz)          # matin
        elif 17 <= hour <= 19 and res and biz and r.random() < 0.6:
            start, end = r.choice(biz), r.choice(res)          # soir
        else:
            start = r.choice(self.by_city[city])
            end = start if r.random() < 0.03 else r.choice(self.by_city[city])
        if end == self.drain and start != end:
            end = self._end(city, start)
        return [self.new_trip(city, start, end)]


def event(trip, status, ts):
    ended = status == "ENDED"
    return {
        "trip_id": trip["trip_id"], "user_id": trip["user_id"],
        "vehicle_id": trip["vehicle_id"], "vehicle_type": trip["vehicle_type"],
        "start_station": trip["start"],
        "end_station": trip["end"] if ended else None,
        "city": trip["city"], "status": status,
        "duration_s": trip["dur"] if ended else None,
        "distance_km": trip["dist"] if ended else None,
        "battery_pct": trip["bat"],
        "price_mad": trip["price"] if ended else None,
        "event_time": iso(ts),
    }


def step_delay(rng, trip, status):
    if status == "UNLOCKED":
        return timedelta(seconds=rng.randint(60, 300))
    if status == "CANCELLED":
        return timedelta(seconds=rng.randint(30, 300))
    if status == "FAULT_REPORTED":
        return timedelta(seconds=rng.randint(60, 600))
    if status == "ENDED":
        return timedelta(seconds=trip["dur"])
    return timedelta(0)


# --------------------------------------------------------------------------
# Mode file
# --------------------------------------------------------------------------
def run_file(args, gen, rng):
    n = args.n
    base_n = int(n / 1.02)
    start = datetime(2026, 11, 1, tzinfo=UTC)
    hour_w = [1, 1, 1, 1, 1, 2, 4, 10, 14, 8, 5, 5,
              6, 6, 5, 5, 6, 10, 14, 9, 5, 3, 2, 1]
    events = []
    while len(events) < base_n:
        hour = rng.choices(range(24), hour_w)[0]
        t0 = start + timedelta(days=rng.randrange(28), hours=hour,
                               minutes=rng.randrange(60),
                               seconds=rng.randrange(60))
        for trip in gen.next_trips(hour):
            t = t0
            for st in trip["plan"]:
                t = t + step_delay(rng, trip, st)
                events.append((t, event(trip, st, t)))
            t0 = t0 + timedelta(minutes=45)
    events = events[:base_n]

    rows = []
    for t, e in events:
        arrival = t
        if rng.random() < 0.05:                       # evenement en retard
            arrival = t + timedelta(seconds=rng.randint(60, 900))
        rows.append((arrival, e))
    for arrival, e in rng.sample(rows, n - base_n):   # doublons
        rows.append((arrival + timedelta(seconds=rng.randint(0, 30)), dict(e)))
    rows.sort(key=lambda x: x[0])

    out = args.out or os.path.join(HERE, "trips_history.jsonl")
    with open(out, "w", encoding="utf-8") as f:
        for _, e in rows:
            f.write(json.dumps(e, ensure_ascii=False) + "\n")
    counts = {}
    for _, e in rows:
        counts[e["status"]] = counts.get(e["status"], 0) + 1
    print("%d evenements ecrits dans %s" % (len(rows), out))
    print("repartition :", counts)


# --------------------------------------------------------------------------
# Mode kafka
# --------------------------------------------------------------------------
def run_kafka(args, gen, rng):
    try:
        from kafka import KafkaProducer
    except ImportError:
        sys.exit("Module manquant : pip install kafka-python")
    prod = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"))
    pending, sent = [], 0
    next_tick = time.time()
    print("Envoi vers %s, topic '%s', %d evt/s (Ctrl+C pour arreter)"
          % (args.bootstrap, args.topic, args.rate))
    try:
        while args.max is None or sent < args.max:
            now = datetime.now(UTC)
            if pending and (len(pending) >= 300 or rng.random() < 0.55):
                i = rng.randrange(len(pending))
                trip, plan = pending[i]
                st = plan.pop(0)
                if not plan:
                    pending.pop(i)
            else:
                trips = gen.next_trips((now.hour + 1) % 24)   # heure Maroc
                for tr in trips[1:]:
                    pending.append((tr, list(tr["plan"])))
                trip = trips[0]
                plan = list(trip["plan"])
                st = plan.pop(0)
                if plan:
                    pending.append((trip, plan))
            ts = now
            if rng.random() < 0.05:                            # en retard
                ts = now - timedelta(seconds=rng.randint(60, 900))
            ev = event(trip, st, ts)
            prod.send(args.topic, key=ev["trip_id"], value=ev)
            if rng.random() < 0.02:                            # doublon
                prod.send(args.topic, key=ev["trip_id"], value=ev)
            sent += 1
            if sent % 200 == 0:
                print("%d evenements envoyes" % sent)
            next_tick += 1.0 / args.rate
            delay = next_tick - time.time()
            if delay > 0:
                time.sleep(delay)
    except KeyboardInterrupt:
        pass
    finally:
        prod.flush()
        print("Arret. Total envoye : %d" % sent)


# --------------------------------------------------------------------------
def main():
    p = argparse.ArgumentParser(description="Generateur Pedali")
    p.add_argument("--mode", choices=["file", "kafka", "stations"], required=True)
    p.add_argument("--n", type=int, default=50000, help="nb d'evenements (mode file)")
    p.add_argument("--rate", type=int, default=20, help="evenements/s (mode kafka)")
    p.add_argument("--max", type=int, default=None, help="nb max d'evenements (kafka)")
    p.add_argument("--bootstrap", default="localhost:29092",
                   help="depuis un conteneur : kafka:9092")
    p.add_argument("--topic", default="trips")
    p.add_argument("--out", default=None)
    p.add_argument("--stations", default=os.path.join(HERE, "stations.json"))
    p.add_argument("--seed", type=int, default=7)
    args = p.parse_args()

    if args.mode == "stations":
        ensure_stations(args.stations, force=True)
        return
    stations = ensure_stations(args.stations)
    rng = random.Random(args.seed)
    tid0 = 1 if args.mode == "file" else int(time.time()) % 10000000
    gen = TripGen(stations, rng, tid_start=tid0)
    print("Scenarios : station qui se vide = %s | boucle Marrakech = %s | "
          "vehicule en panne = %s" % (gen.drain, " -> ".join(gen.loop), FAULTY_VEHICLE))
    if args.mode == "file":
        run_file(args, gen, rng)
    else:
        run_kafka(args, gen, rng)


if __name__ == "__main__":
    main()
