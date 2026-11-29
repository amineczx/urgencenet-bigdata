import argparse
import json
import random
import time
from datetime import datetime, timedelta, timezone

CITIES = [
    ("Casablanca", "GHT-Atlantique", "CAS", 33.5731, -7.5898),
    ("Rabat", "GHT-Atlantique", "RAB", 34.0209, -6.8416),
    ("Marrakech", "GHT-Sud", "MAR", 31.6295, -7.9811),
    ("Tanger", "GHT-Nord", "TAN", 35.7595, -5.8340),
]
TYPES = ["CHU", "HOPITAL_REGIONAL", "CLINIQUE", "CENTRE_SANTE"]
DEPARTMENTS = ["Traumatologie", "Cardiologie", "Pédiatrie", "Urgences Générales", "Neurologie"]

def build_facilities():
    facilities = []
    for i in range(1, 41):
        city, group, code, lat, lon = CITIES[(i - 1) % 4]
        ftype = TYPES[0] if i <= 4 else TYPES[(i - 1) % 4]
        beds = 600 if ftype == "CHU" else (300 if ftype == "HOPITAL_REGIONAL" else (120 if ftype == "CLINIQUE" else 40))
        facilities.append({
            "facility_id": f"F-{i:03d}",
            "name": f"{ftype.replace('_', ' ').title()} {city} {i}",
            "city": city,
            "hospital_group": group,
            "type": ftype,
            "beds": beds,
            "latitude": round(lat + random.uniform(-0.04, 0.04), 5),
            "longitude": round(lon + random.uniform(-0.04, 0.04), 5),
            "code": code,
        })
    return facilities

def generate_visit_events(visit_num, facilities, base_time):
    fac = random.choice(facilities)
    visit_id = f"V-{visit_num:07d}"
    patient_id = f"P-{random.randint(1, 9500):05d}"
    dept = random.choice(DEPARTMENTS)
    priority = random.choices([1, 2, 3, 4, 5], weights=[10, 20, 35, 25, 10])[0]
    wait_min = random.randint(5, 75)
    t0 = base_time
    t1 = t0 + timedelta(minutes=random.randint(2, 10))
    t2 = t0 + timedelta(minutes=wait_min)
    t3 = t2 + timedelta(minutes=random.randint(15, 90))
    desk_id = f"T-{fac['code']}-{random.randint(1, 4):02d}"

    events = [
        {"visit_id": visit_id, "patient_id": patient_id, "facility_id": fac["facility_id"], "city": fac["city"],
         "status": "ARRIVED", "priority": None, "wait_minutes": None, "department": dept, "desk_id": None,
         "transfer_to": None, "event_time": t0.strftime("%Y-%m-%dT%H:%M:%SZ")},
        {"visit_id": visit_id, "patient_id": patient_id, "facility_id": fac["facility_id"], "city": fac["city"],
         "status": "TRIAGED", "priority": priority, "wait_minutes": None, "department": dept, "desk_id": desk_id,
         "transfer_to": None, "event_time": t1.strftime("%Y-%m-%dT%H:%M:%SZ")},
        {"visit_id": visit_id, "patient_id": patient_id, "facility_id": fac["facility_id"], "city": fac["city"],
         "status": "CARE_STARTED", "priority": priority, "wait_minutes": wait_min, "department": dept, "desk_id": None,
         "transfer_to": None, "event_time": t2.strftime("%Y-%m-%dT%H:%M:%SZ")},
    ]

    if random.random() < 0.18:
        dest = random.choice([f for f in facilities if f["facility_id"] != fac["facility_id"]])
        events.append({
            "visit_id": visit_id, "patient_id": patient_id, "facility_id": fac["facility_id"], "city": fac["city"],
            "status": "TRANSFERRED", "priority": priority, "wait_minutes": None, "department": dept, "desk_id": None,
            "transfer_to": dest["facility_id"], "event_time": t3.strftime("%Y-%m-%dT%H:%M:%SZ")
        })
    else:
        events.append({
            "visit_id": visit_id, "patient_id": patient_id, "facility_id": fac["facility_id"], "city": fac["city"],
            "status": "DISCHARGED", "priority": priority, "wait_minutes": None, "department": dept, "desk_id": None,
            "transfer_to": None, "event_time": t3.strftime("%Y-%m-%dT%H:%M:%SZ")
        })

    if random.random() < 0.08:
        events.append(dict(random.choice(events)))
    return events

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["file", "kafka"], default="file")
    parser.add_argument("--n", type=int, default=50000)
    parser.add_argument("--rate", type=int, default=20)
    parser.add_argument("--bootstrap-server", default="kafka:9092")
    parser.add_argument("--topic", default="urgences")
    args = parser.parse_args()

    random.seed(42)
    facilities = build_facilities()
    with open("facilities.json", "w", encoding="utf-8") as f:
        clean_fac = [{k: v for k, v in item.items() if k != "code"} for item in facilities]
        json.dump(clean_fac, f, ensure_ascii=False, indent=2)

    if args.mode == "file":
        all_events = []
        visit_num = 1
        start = datetime(2026, 11, 15, 0, 0, 0, tzinfo=timezone.utc)
        while len(all_events) < args.n:
            base = start + timedelta(seconds=visit_num * 30)
            all_events.extend(generate_visit_events(visit_num, facilities, base))
            visit_num += 1
        all_events = all_events[:args.n]
        with open("urgences_history.jsonl", "w", encoding="utf-8") as f:
            for ev in all_events:
                f.write(json.dumps(ev, ensure_ascii=False) + "\n")
        print(f"Généré : {len(all_events)} événements dans urgences_history.jsonl et 40 lignes dans facilities.json")
    else:
        from kafka import KafkaProducer
        producer = KafkaProducer(bootstrap_servers=args.bootstrap_server, value_serializer=lambda v: json.dumps(v).encode("utf-8"))
        visit_num = 1
        while True:
            now = datetime.now(timezone.utc)
            for ev in generate_visit_events(visit_num, facilities, now):
                if random.random() < 0.05:
                    late_dt = now - timedelta(minutes=15)
                    ev["event_time"] = late_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
                producer.send(args.topic, ev)
                time.sleep(1.0 / args.rate)
            visit_num += 1

if __name__ == "__main__":
    main()