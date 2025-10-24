#!/usr/bin/env python3
import argparse
import json
import os
import random
import signal
import sys
import time
from typing import List
from confluent_kafka import Consumer

shutdown = False
def _handle_signal(signum, frame):
    global shutdown
    shutdown = True

# Register graceful shutdown on Ctrl+C / kill
signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


def _prompt(prompt: str, default: str | None = None) -> str:
    try:
        txt = input(f"{prompt}{f' [{default}]' if default is not None else ''}: ").strip()
        return txt if txt else (default if default is not None else "")
    except EOFError:
        # Non-interactive env (e.g., container without TTY): fall back to default
        return default if default is not None else ""


def _prompt_bool(prompt: str, default: bool = False) -> bool:
    d = "y" if default else "n"
    ans = _prompt(f"{prompt} (y/n)", d).lower()
    return ans in ("y", "yes")


def _prompt_list(prompt: str, default: List[str] | None = None) -> List[str]:
    d = ",".join(default) if default else ""
    raw = _prompt(prompt + " (comma-separated)", d)
    items = [t.strip() for t in raw.split(",") if t.strip()]
    return list(dict.fromkeys(items))  # de-dup preserving order


def to_json_record(msg):
    """Convert a Kafka message to JSON-friendly dict like kcat -J."""
    headers = msg.headers() or []
    hdrs_flat = []
    for name, value in headers:
        hdrs_flat.append(name)
        if value is None:
            hdrs_flat.append("")
        else:
            try:
                hdrs_flat.append(value.decode("utf-8"))
            except Exception:
                hdrs_flat.append(value.hex())

    key = msg.key()
    val = msg.value()
    return {
        "topic": msg.topic(),
        "partition": msg.partition(),
        "offset": msg.offset(),
        "tstype": "create",
        "ts": msg.timestamp()[1],  # (type, ts)
        "key": None if key is None else key.decode("utf-8", errors="ignore"),
        "payload": None if val is None else val.decode("utf-8", errors="ignore"),
        "headers": hdrs_flat
    }


def _gather_runtime_inputs(args):
    # If topics were provided via CLI, assume all inputs came via CLI.
    # Otherwise, prompt interactively.
    interactive = not bool(args.topic)

    bootstrap = args.bootstrap if args.bootstrap else (
        _prompt("Kafka bootstrap servers", "localhost:9092") if interactive else "localhost:9092"
    )
    topics = args.topic if args.topic else _prompt_list("Topic(s) to consume", [])
    if not topics:
        print("No topics provided. Exiting.", file=sys.stderr)
        sys.exit(2)

    group = "consuming" + random.randint(1, 1000000).__str__()
    return bootstrap, topics, group


def main():
    ap = argparse.ArgumentParser(description="Capture Kafka messages to JSONL")
    ap.add_argument("--bootstrap", help="Kafka bootstrap servers")
    ap.add_argument("--topic", action="append", help="Topic to consume (repeatable)")
    args = ap.parse_args()

    bootstrap, topics, group = _gather_runtime_inputs(args)

    conf = {
        "bootstrap.servers": bootstrap,
        "group.id": group,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    }

    print(f">> Connecting to Kafka at {bootstrap} with group {group}")
    print(f">> Configuration: {conf}")
    print(f">> Topics to subscribe: {topics}")

    c = Consumer(conf)
    unique_topics = list(dict.fromkeys(topics))
    print(f">> Subscribing to {len(unique_topics)} unique topics")
    out_dir = "/data"
    try:
        c.subscribe(unique_topics)
        print(f">> Successfully subscribed to topics: {unique_topics}")
        print(f">> Capturing from topics to directory {out_dir}")
    except Exception as e:
        print(f">> Error during subscription: {e}")
        try:
            _ = c.list_consumer_groups(timeout=5)
            print(f">> Consumer group metadata retrieval OK")
        except Exception as meta_e:
            print(f">> Metadata retrieval failed: {meta_e}")
        c.close()
        return

    os.makedirs(out_dir, exist_ok=True)

    # Clean per-topic jsonl files for a fresh run
    for topic in unique_topics:
        fp = os.path.join(out_dir, f"{topic}.jsonl")
        if os.path.exists(fp):
            try:
                os.remove(fp)
                print(f">> Removed existing file for topic '{topic}': {fp}")
            except OSError as e:
                print(f">> Failed to remove file {fp}: {e}")

    topic_files = {}
    count = 0

    start_time = time.time()
    end_time = (start_time + 30)

    try:
        while True:
            if shutdown:
                print(">> Received shutdown signal, stopping.")
                break

            if end_time is not None and time.time() >= end_time:
                print(">> Max runtime reached, stopping.")
                break

            msg = c.poll(0.5)
            if msg is None:
                continue

            if msg.error():
                # You may want to log/handle specific errors
                continue

            rec = to_json_record(msg)
            topic = rec["topic"]

            if topic not in topic_files:
                filename = os.path.join(out_dir, f"{topic}.jsonl")
                topic_files[topic] = open(filename, "w", encoding="utf-8")
                print(f">> Created output file: {filename}")

            topic_files[topic].write(json.dumps(rec, ensure_ascii=False) + "\n")
            count += 1

    finally:
        for f in topic_files.values():
            try:
                f.flush()
                f.close()
            except Exception:
                pass
        c.close()

    print(f">> Wrote {count} records to {len(topic_files)} topic files in {out_dir}")


if __name__ == "__main__":
    main()
