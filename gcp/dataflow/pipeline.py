"""Apache Beam / Dataflow pipeline: validate, dead-letter, dedup, 5-minute event-time windows.

Local test with DirectRunner (run from the project root, after python run_all.py):
    python -m gcp.dataflow.pipeline --input_file workspace/source/gps_events.json --kind gps --output out/gps

Dataflow (streaming):
    python -m gcp.dataflow.pipeline --project P --kind gps --runner DataflowRunner --streaming \
        --region asia-south1 --temp_location gs://BUCKET/tmp --setup_file ./setup.py \
        --service_account_email sa-processing@P.iam.gserviceaccount.com
"""
import argparse
import json
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.transforms import trigger, window

from citypulse import validation as V

WINDOW_SEC, ALLOWED_LATENESS_SEC = 300, 600
TABLES = {"gps": "raw.gps_events_stream", "trip": "raw.trip_events_stream",
          "payment": "raw.payments_stream"}
FIELDS = {
    "gps": ["event_id", "trip_id", "vehicle_id", "event_time", "publish_time", "processing_time",
            "latitude", "longitude", "speed_kmph", "heading", "device_id"],
    "trip": ["event_id", "trip_id", "status", "source_sequence", "event_time", "publish_time",
             "processing_time"],
    "payment": ["payment_id", "trip_id", "payment_time", "amount", "payment_status",
                "payment_method", "transaction_reference"]}


class Validate(beam.DoFn):
    def __init__(self, kind):
        self.kind = kind

    def process(self, raw):
        text = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
        rec = V.parse_json(text)
        if rec is None:
            clean, reason = None, "MALFORMED_JSON"
        else:
            clean, reason = (V.validate_gps if self.kind == "gps" else V.validate_stream)(rec)
        if reason:
            yield beam.pvalue.TaggedOutput("rejected", {
                "source": self.kind, "record_id": (rec or {}).get("event_id"), "reason_code": reason,
                "raw_record": text, "rejected_at": datetime.now(timezone.utc).isoformat()})
            return
        wanted = {"trip": "TRIP_STATUS", "payment": "PAYMENT"}.get(self.kind)
        if wanted and clean["event_type"] != wanted:
            return                               # other event types have their own job
        flat = {**clean, **clean.get("payload", {}),
                "processing_time": datetime.now(timezone.utc).isoformat()}
        yield {k: flat.get(k) for k in FIELDS[self.kind]}


def epoch(text):
    return datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp()


class AddWindow(beam.DoFn):
    def process(self, kv, win=beam.DoFn.WindowParam, pane=beam.DoFn.PaneInfoParam):
        yield {"window_start": win.start.to_utc_datetime().isoformat(), "events": kv[1],
               "pane_index": pane.index, "kind": kv[0]}


class CountDistinct(beam.CombineFn):
    """Count unique ids, so a redelivered message never inflates a window."""

    def create_accumulator(self):
        return set()

    def add_input(self, acc, item):
        acc.add(item)
        return acc

    def merge_accumulators(self, accumulators):
        return set().union(*accumulators)

    def extract_output(self, acc):
        return len(acc)


def windowed_counts(rows, kind):
    """Fixed event-time windows; a late element re-fires the window with the corrected total."""
    return (rows
            | "Window" >> beam.WindowInto(
                window.FixedWindows(WINDOW_SEC),
                trigger=trigger.AfterWatermark(late=trigger.AfterCount(1)),
                allowed_lateness=ALLOWED_LATENESS_SEC,
                accumulation_mode=trigger.AccumulationMode.ACCUMULATING)
            | "Key" >> beam.Map(lambda r: (kind, r.get("event_id") or r["payment_id"]))
            | "Count" >> beam.CombinePerKey(CountDistinct())
            | "Meta" >> beam.ParDo(AddWindow()))


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--kind", choices=list(TABLES), required=True)
    ap.add_argument("--project")
    ap.add_argument("--input_file")
    ap.add_argument("--output", default="out/result")
    args, rest = ap.parse_known_args(argv)
    if args.project:
        rest.append(f"--project={args.project}")

    with beam.Pipeline(options=PipelineOptions(rest)) as p:
        if args.input_file:
            raw = p | "ReadFile" >> beam.io.ReadFromText(args.input_file)
        else:
            raw = p | "ReadPubSub" >> beam.io.ReadFromPubSub(
                subscription=f"projects/{args.project}/subscriptions/{args.kind}-events-dataflow",
                id_label="event_id", timestamp_attribute="event_time")
        out = raw | "Validate" >> beam.ParDo(Validate(args.kind)).with_outputs("rejected", main="valid")

        valid = out.valid
        timed = valid
        if args.input_file:                      # batch replay: event time becomes the timestamp
            timed = valid | "Stamp" >> beam.Map(lambda r: window.TimestampedValue(
                r, epoch(r.get("event_time") or r["payment_time"])))
            valid = (valid
                     | "KeyById" >> beam.Map(lambda r: (r.get("event_id") or r["payment_id"], r))
                     | "Dedup" >> beam.CombinePerKey(lambda values: next(iter(values)))
                     | "Values" >> beam.Values())
        if args.kind == "trip":                  # trip demand = bookings per window
            timed = timed | "Bookings" >> beam.Filter(lambda r: r["status"] == "BOOKED")
        counts = windowed_counts(timed, args.kind)

        if args.input_file:
            for name, pc in (("valid", valid), ("rejected", out.rejected), ("windows", counts)):
                pc | f"Write_{name}" >> beam.Map(json.dumps) | f"File_{name}" >> beam.io.WriteToText(
                    f"{args.output}-{name}", file_name_suffix=".json")
        else:
            write = lambda table: beam.io.WriteToBigQuery(
                f"{args.project}:{table}", method="STREAMING_INSERTS",
                create_disposition="CREATE_NEVER" if not table.endswith("windows") else "CREATE_IF_NEEDED",
                schema=None if not table.endswith("windows")
                else "window_start:TIMESTAMP,events:INTEGER,pane_index:INTEGER,kind:STRING",
                write_disposition="WRITE_APPEND")
            valid | "WriteValid" >> write(TABLES[args.kind])
            counts | "WriteWindows" >> write("refined.stream_windows")
            out.rejected | "WriteRejected" >> write("audit.rejected_events")
            (out.rejected
             | "Encode" >> beam.Map(lambda r: json.dumps(r).encode())
             | "DeadLetter" >> beam.io.WriteToPubSub(f"projects/{args.project}/topics/dead-letter"))


if __name__ == "__main__":
    main()
