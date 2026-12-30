"""Publish synthetic events to Pub/Sub.  python gcp/publish_events.py --project PROJECT

Attributes: event_id (Dataflow dedup) and event_time (Dataflow element timestamp).
"""
import argparse
import json
from pathlib import Path

from google.cloud import pubsub_v1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--project", required=True)
    ap.add_argument("--source_dir", default="workspace/source")
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()
    client, futures = pubsub_v1.PublisherClient(), []
    for filename in ("stream_events.json", "gps_events.json"):
        lines = (Path(args.source_dir) / filename).read_text(encoding="utf-8").splitlines()
        for line in lines[:args.limit or None]:
            try:
                rec = json.loads(line)
                attrs = {"event_id": rec["event_id"], "event_time": rec["event_time"] + "Z"}
                kind = rec.get("event_type", "GPS")
            except (ValueError, KeyError):
                attrs, kind = {}, "GPS"          # poison message: published as-is on purpose
            topic = {"TRIP_STATUS": "trip-events", "PAYMENT": "payment-events"}.get(kind, "gps-events")
            futures.append(client.publish(client.topic_path(args.project, topic), line.encode(), **attrs))
    for f in futures:
        f.result()
    print("published", len(futures))


if __name__ == "__main__":
    main()
