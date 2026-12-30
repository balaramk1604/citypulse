"""Synthetic data generator with deliberately injected quality problems. No real people."""
import csv
import json
import random
from datetime import datetime, timedelta

from .config import SETTINGS


def ts(d):
    return d.isoformat(timespec="seconds")


def write_csv(path, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def write_jsonl(path, lines):
    with open(path, "w", encoding="utf-8") as f:
        for line in lines:
            f.write((line if isinstance(line, str) else json.dumps(line)) + "\n")


def generate(ws, trips=None, gps=None, seed=None):
    n_trips = trips or SETTINGS["trips"]
    n_gps = gps or SETTINGS["gps_events"]
    rnd = random.Random(SETTINGS["seed"] if seed is None else seed)
    zones, box = SETTINGS["zones"], SETTINGS["bbox"]
    start = datetime.fromisoformat(SETTINGS["start_date"])
    n_veh, n_drv = max(50, n_trips // 60), max(60, n_trips // 50)

    vehicles = [{"vehicle_id": f"V{i:04d}",
                 "vehicle_type": rnd.choice(["AUTO", "SEDAN", "SUV", "BIKE"]),
                 "capacity": rnd.choice([1, 3, 4, 6]),
                 "service_zone": rnd.choice(zones),
                 "active_flag": "Y" if rnd.random() > 0.03 else "N"} for i in range(1, n_veh + 1)]
    drivers = [{"driver_id": f"D{i:04d}",
                "driver_type": rnd.choice(["FULL_TIME", "PART_TIME", "CONTRACT"]),
                "home_zone": rnd.choice(zones),
                "active_flag": "Y" if rnd.random() > 0.03 else "N"} for i in range(1, n_drv + 1)]

    trip_rows, payments, incidents, stream = [], [], [], []
    ev_no = pay_no = 0

    def event(etype, when, payload, delay=None):
        nonlocal ev_no
        ev_no += 1
        if delay is None:
            r = rnd.random()
            # mostly seconds; a few out-of-order (minutes) and very late (hours)
            delay = rnd.randint(1, 20) if r < 0.96 else (
                rnd.randint(150, 600) if r < 0.99 else rnd.randint(1800, 7200))
        stream.append({"event_id": f"E{ev_no:08d}", "event_type": etype,
                       "event_time": ts(when), "publish_time": ts(when + timedelta(seconds=delay)),
                       "schema_version": "1.0", "payload": payload})

    for i in range(1, n_trips + 1):
        tid = f"T{i:06d}"
        veh, drv = rnd.choice(vehicles), rnd.choice(drivers)
        hour = rnd.choices(range(24), weights=[1,1,1,1,1,2,4,7,9,8,5,5,6,5,4,5,7,9,10,8,6,4,3,2])[0]
        booked = start + timedelta(days=rnd.randrange(SETTINGS["days"]), hours=hour,
                                   seconds=rnd.randrange(3600))
        assigned = booked + timedelta(seconds=rnd.randint(20, 180))
        arrived = assigned + timedelta(seconds=rnd.randint(120, 900))
        started = arrived + timedelta(seconds=rnd.randint(30, 300))
        ended = started + timedelta(seconds=rnd.randint(300, 3000))
        pickup = rnd.choice(zones)
        fare = round(rnd.uniform(60, 650), 2)
        lifecycle = [("BOOKED", booked), ("DRIVER_ASSIGNED", assigned), ("ARRIVED", arrived),
                     ("STARTED", started), ("COMPLETED", ended)]
        status = "COMPLETED"
        if rnd.random() < 0.12:                      # cancelled at a random stage
            cut = rnd.randint(1, 3)
            lifecycle = lifecycle[:cut]
            lifecycle.append(("CANCELLED", lifecycle[-1][1] + timedelta(seconds=rnd.randint(30, 400))))
            status = "CANCELLED"
        elif rnd.random() < 0.004:                   # impossible: COMPLETED before STARTED
            lifecycle[-1] = ("COMPLETED", started - timedelta(seconds=60))

        trip_rows.append({
            "trip_id": tid, "booking_id": f"B{i:06d}", "rider_id": f"R{rnd.randint(1, n_trips // 4):05d}",
            "driver_id": drv["driver_id"], "vehicle_id": veh["vehicle_id"],
            "pickup_zone": pickup, "drop_zone": rnd.choice(zones), "booking_time": ts(booked),
            "trip_start_time": ts(started) if status == "COMPLETED" else "",
            "trip_end_time": ts(ended) if status == "COMPLETED" else "",
            "trip_status": status,
            # two columns added beyond the brief: needed for reconciliation and channel KPIs
            "booking_channel": rnd.choice(["APP", "APP", "WEB", "CALL_CENTRE", "PARTNER"]),
            "fare_amount": fare})

        for seq, (st, when) in enumerate(lifecycle, 1):
            event("TRIP_STATUS", when, {"trip_id": tid, "status": st, "source_sequence": seq,
                                        "vehicle_id": veh["vehicle_id"], "driver_id": drv["driver_id"]})

        if status == "COMPLETED":
            r = rnd.random()
            if r >= 0.02:                            # 2% unpaid
                amount = fare
                if r < 0.05:
                    amount = round(fare * 0.5, 2)    # partially paid
                elif r < 0.065:
                    amount = round(fare + 50, 2)     # overpaid
                pay_no += 1
                pay = {"payment_id": f"P{pay_no:07d}",
                       # payment system writes trip ids differently (trp-000001)
                       "trip_id": f"trp-{i:06d}" if rnd.random() < 0.3 else tid,
                       "payment_time": ts(ended + timedelta(seconds=rnd.randint(5, 600))),
                       "amount": amount, "payment_status": "CAPTURED",
                       "payment_method": rnd.choice(["UPI", "CARD", "CASH", "WALLET"]),
                       "transaction_reference": f"TXN{pay_no:09d}"}
                if rnd.random() < 0.15:              # arrives by streaming instead of the CSV
                    event("PAYMENT", datetime.fromisoformat(pay["payment_time"]), dict(pay))
                else:
                    payments.append(pay)
                    if rnd.random() < 0.005:         # same charge recorded twice
                        payments.append({**pay, "payment_id": f"P{pay_no:07d}X"})
        if rnd.random() < 0.02:
            when = booked + timedelta(minutes=rnd.randint(1, 30))
            resolved = rnd.random() < 0.85
            incidents.append({
                "incident_id": f"I{len(incidents) + 1:05d}", "trip_id": tid, "incident_time": ts(when),
                "incident_type": rnd.choice(["DELAY", "BREAKDOWN", "ACCIDENT", "COMPLAINT"]),
                "severity": rnd.choice(["LOW", "LOW", "MEDIUM", "HIGH"]),
                "resolution_status": "RESOLVED" if resolved else "OPEN",
                "resolved_time": ts(when + timedelta(minutes=rnd.randint(5, 600))) if resolved else ""})

    for k in range(max(2, n_trips // 1000)):         # orphan payments (unknown trip)
        payments.append({"payment_id": f"PORPH{k:04d}", "trip_id": f"T9{k:05d}",
                         "payment_time": ts(start + timedelta(hours=k)), "amount": 199.0,
                         "payment_status": "CAPTURED", "payment_method": "UPI",
                         "transaction_reference": f"ORPH{k:05d}"})

    gps_rows = []
    for i in range(1, n_gps + 1):
        t = rnd.choice(trip_rows)
        when = datetime.fromisoformat(t["booking_time"]) + timedelta(seconds=rnd.randint(30, 2400))
        r = rnd.random()
        delay = rnd.randint(1, 15) if r < 0.95 else (
            rnd.randint(150, 600) if r < 0.99 else rnd.randint(1800, 7200))
        rec = {"event_id": f"G{i:08d}", "trip_id": t["trip_id"],
               # GPS devices use another vehicle id format
               "vehicle_id": t["vehicle_id"] if rnd.random() < 0.7 else f"veh-{int(t['vehicle_id'][1:])}",
               "event_time": ts(when), "publish_time": ts(when + timedelta(seconds=delay)),
               "latitude": round(rnd.uniform(box["lat_min"], box["lat_max"]), 6),
               "longitude": round(rnd.uniform(box["lon_min"], box["lon_max"]), 6),
               "speed_kmph": round(rnd.uniform(0, 70), 1), "heading": rnd.randrange(360),
               "device_id": f"DEV{t['vehicle_id'][1:]}", "schema_version": "1.0"}
        arrival = rec["publish_time"]
        bad = rnd.random()
        if bad < 0.004:
            rec["latitude"] = 999.0
        elif bad < 0.006:
            rec["speed_kmph"] = -5
        elif bad < 0.007:
            rec = '{"event_id": "BROKEN' + str(i)    # malformed JSON
        gps_rows.append((arrival, i, rec))
        if rnd.random() < 0.01:                      # device resends the same event
            gps_rows.append((arrival, i, rec))

    gps_rows = [r for _, _, r in sorted(gps_rows, key=lambda x: x[:2])]  # arrival order
    stream.sort(key=lambda e: (e["publish_time"], e["event_id"]))
    stream += rnd.sample(stream, len(stream) // 200)  # resent stream events

    write_csv(ws.source / "vehicles.csv", vehicles)
    write_csv(ws.source / "drivers.csv", drivers)
    write_csv(ws.source / "trips.csv", trip_rows)
    write_csv(ws.source / "payments.csv", payments)
    write_csv(ws.source / "service_incidents.csv", incidents)
    write_jsonl(ws.source / "gps_events.json", gps_rows)
    write_jsonl(ws.source / "stream_events.json", stream)
    return {"trips": len(trip_rows), "gps_records": len(gps_rows),
            "stream_events": len(stream), "payments_csv": len(payments)}
