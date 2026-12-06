"""Stream Citi Bike station availability (GBFS station_status) into a Fabric Eventstream.

Every ~60 s (the feed's ttl) it downloads station_status.json and sends ONE EVENT PER STATION
REPORT THAT IS NEW: a station is sent only when its `last_reported` changed since the last poll
(or the first time it is seen). About a third of each poll is an exact repeat of the previous one;
sending repeats would waste capacity and inflate per-hour sample counts in KQL.

usage:
  pip install -r poller/requirements.txt
  python poller/poller.py --dry-run --max-polls 2   # no Fabric needed: print what would be sent
  python poller/poller.py                           # stream (Ctrl+C to stop)
  python poller/poller.py --minutes 60              # stream for one hour, then exit (Cloud Run job)

config (environment or poller/.env — never commit .env):
  EVENTSTREAM_CONN_STR  Eventstream → Custom endpoint → Event Hub connection string (required
                        unless --dry-run). It is a secret.
  GBFS_STATUS_URL       optional; default: resolved from GBFS_DISCOVERY_URL
  GBFS_DISCOVERY_URL    optional; default https://gbfs.citibikenyc.com/gbfs/gbfs.json

Station state is kept in memory, so after a restart the first poll sends every station once.
"""
import argparse
import json
import os
import pathlib
import signal
import time

import requests

DISCOVERY_DEFAULT = "https://gbfs.citibikenyc.com/gbfs/gbfs.json"
MIN_INTERVAL_S = 60


def load_env():
    try:
        from dotenv import load_dotenv
    except ImportError:
        return
    load_dotenv(pathlib.Path(__file__).with_name(".env"))


def resolve_status_url(session):
    if os.environ.get("GBFS_STATUS_URL"):
        return os.environ["GBFS_STATUS_URL"]
    feeds = session.get(os.environ.get("GBFS_DISCOVERY_URL", DISCOVERY_DEFAULT), timeout=30).json()["data"]
    lang = feeds.get("en") or next(iter(feeds.values()))
    return next(f["url"] for f in lang["feeds"] if f["name"] == "station_status")


def new_reports(stations, seen):
    """Stations whose last_reported changed since the previous poll; updates `seen` in place."""
    fresh = []
    for s in stations:
        sid, rep = s.get("station_id"), s.get("last_reported")
        if sid is None or seen.get(sid) == rep:
            continue
        seen[sid] = rep
        fresh.append(s)
    return fresh


class Sender:
    """Sends JSON events to the Eventstream custom endpoint (Event Hubs protocol), in batches."""

    def __init__(self, conn_str):
        from azure.eventhub import EventHubProducerClient  # only needed when actually sending
        self.producer = EventHubProducerClient.from_connection_string(conn_str)

    def send(self, records):
        from azure.eventhub import EventData
        batch = self.producer.create_batch()
        for r in records:
            ev = EventData(json.dumps(r))
            try:
                batch.add(ev)
            except ValueError:                   # batch full → send it and start a new one
                self.producer.send_batch(batch)
                batch = self.producer.create_batch()
                batch.add(ev)
        if len(batch):
            self.producer.send_batch(batch)

    def close(self):
        self.producer.close()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true", help="do not send; print what would be sent")
    ap.add_argument("--max-polls", type=int, default=0, help="stop after N polls (0 = no limit)")
    ap.add_argument("--minutes", type=float, default=float(os.environ.get("RUN_MINUTES", 0)),
                    help="stop after this many minutes (0 = no limit); env RUN_MINUTES")
    args = ap.parse_args()

    # Cloud Run (and docker stop) end a container with SIGTERM: treat it like Ctrl+C so the
    # Eventstream connection is closed cleanly.
    signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
    deadline = time.monotonic() + args.minutes * 60 if args.minutes else None

    load_env()
    session = requests.Session()
    session.headers["User-Agent"] = "fabric-bikeshare-demo/1.0"
    url = resolve_status_url(session)
    sender = None if args.dry_run else Sender(os.environ["EVENTSTREAM_CONN_STR"])
    print(f"polling {url} ({'dry run' if args.dry_run else 'sending to Eventstream'})")

    seen = {}       # station_id -> last_reported already sent
    polls = 0
    try:
        while True:
            wait = MIN_INTERVAL_S
            try:
                data = session.get(url, timeout=30).json()
                feed_ts = data["last_updated"]
                stations = data["data"]["stations"]
                fresh = new_reports(stations, seen)
                if fresh and sender:
                    sender.send([{**s, "feed_last_updated": feed_ts} for s in fresh])
                print(f"{time.strftime('%H:%M:%S')} feed@{feed_ts}: {len(stations)} stations, "
                      f"{'would send' if args.dry_run else 'sent'} {len(fresh)} new reports, "
                      f"skipped {len(stations) - len(fresh)} unchanged", flush=True)
                wait = max(MIN_INTERVAL_S, int(data.get("ttl", MIN_INTERVAL_S)))
            except (requests.RequestException, ValueError, KeyError) as e:
                # a bad poll (network blip, malformed JSON) should not kill a long-running stream
                print(f"{time.strftime('%H:%M:%S')} poll failed, retrying next cycle: {e!r}", flush=True)
            polls += 1
            if args.max_polls and polls >= args.max_polls:
                break
            if deadline and time.monotonic() + wait >= deadline:
                print(f"time limit of {args.minutes:g} min reached")
                break
            time.sleep(wait)
    except KeyboardInterrupt:
        print("stopped")
    finally:
        if sender:
            sender.close()


if __name__ == "__main__":
    main()
