#!/usr/bin/env python3
import argparse, json, sys, os, glob
from typing import Iterable, List, Tuple, Optional, Any
from confluent_kafka import Producer
import subprocess

from confluent_kafka.admin import AdminClient


def parse_headers(h: Any) -> List[Tuple[str, Optional[bytes]]]:
    """
    Return headers as list[(name, value_bytes_or_None)].
    Supports:
      - ["k","v","k2","v2"]
      - [{"name":"k","value":"v"}, ...]
      - [["k","v"], ["k2","v2"]]
      - "k:v\x01k2:v2"  (single concatenated string with 0x01 separator)
      - None / "" -> []
    """
    if h is None or h == "":
        return []

    # Single concatenated string with \x01 separators
    if isinstance(h, str):
        parts = h.split("\x01")
        out: List[Tuple[str, Optional[bytes]]] = []
        for part in parts:
            if not part:
                continue
            if ":" in part:
                name, val = part.split(":", 1)
            else:
                name, val = part, ""
            out.append((name, val.encode("utf-8")))
        return out

    if isinstance(h, list):
        if not h:
            return []
        first = h[0]
        # Array of objects
        if isinstance(first, dict):
            out = []
            for d in h:
                name = str(d.get("name", "") or "")
                val = d.get("value")
                if val is None:
                    out.append((name, None))
                else:
                    # Allow arrays/numbers; stringify then encode
                    if not isinstance(val, (str, bytes)):
                        val = json.dumps(val, ensure_ascii=False)
                    if isinstance(val, str):
                        val = val.encode("utf-8")
                    out.append((name, val))
            return out
        # Array of pairs
        if isinstance(first, list):
            out = []
            for pair in h:
                name = str(pair[0] if len(pair) > 0 else "" or "")
                val = pair[1] if len(pair) > 1 else ""
                if val is None:
                    out.append((name, None))
                else:
                    if not isinstance(val, (str, bytes)):
                        val = json.dumps(val, ensure_ascii=False)
                    if isinstance(val, str):
                        val = val.encode("utf-8")
                    out.append((name, val))
            return out
        # Flat alternating array of strings
        if isinstance(first, str):
            out = []
            for i in range(0, len(h), 2):
                name = str(h[i] if i < len(h) else "" or "")
                val = h[i + 1] if i + 1 < len(h) else ""
                if val is None:
                    out.append((name, None))
                else:
                    if not isinstance(val, (str, bytes)):
                        val = json.dumps(val, ensure_ascii=False)
                    if isinstance(val, str):
                        val = val.encode("utf-8")
                    out.append((name, val))
            return out

    # Fallback: ignore unknown types
    return []


def delete_local_topic(topic):
    bootstrap = "localhost:9092"
    print(f">> Deleting Kafka topic '{topic}' via AdminClient on {bootstrap} ...")
    admin = AdminClient({'bootstrap.servers': bootstrap})
    fs = admin.delete_topics([topic], operation_timeout=10)
    for t, f in fs.items():
        try:
            f.result()
            print(f">> Successfully deleted topic: {t}")
        except Exception as e:
            print(f">> Failed to delete topic {t}: {e}")

def main() -> None:
    ap = argparse.ArgumentParser(description="Replay captured topic data to local Kafka, preserving keys & headers.")
    ap.add_argument("--input", default="./data/", help="Directory containing .jsonl files or single .jsonl file")
    ap.add_argument("--linger-ms", type=int, default=50)
    ap.add_argument("--acks", default="all")
    ap.add_argument("--dry-run", action="store_true", help="Parse & print summary, do not produce")
    args = ap.parse_args()

    conf = {
        "bootstrap.servers": "localhost:9092",
        "linger.ms": args.linger_ms,
        "acks": args.acks,
    }
    p = Producer(conf)

    # Find all .jsonl files to process
    if os.path.isfile(args.input):
        # Single file - extract topic from filename
        jsonl_files = [(args.input, os.path.splitext(os.path.basename(args.input))[0])]
    else:
        # Directory - find all .jsonl files
        pattern = os.path.join(args.input, "*.jsonl")
        jsonl_files = []
        for filepath in glob.glob(pattern):
            filename = os.path.basename(filepath)
            topic_name = os.path.splitext(filename)[0]
            jsonl_files.append((filepath, topic_name))
    
    if not jsonl_files:
        print(f"No .jsonl files found in {args.input}")
        return
    
    print(f"Found {len(jsonl_files)} topic files to replay:")
    for filepath, topic in jsonl_files:
        print(f"  {filepath} -> topic: {topic}")
    
    total_sent = 0
    total_skipped = 0

    for filepath, topic_name in jsonl_files:
        print(f"\n>> Processing {filepath} -> {topic_name}")
        sent = 0
        skipped = 0
        delete_local_topic(topic_name)

        with open(filepath, "r", encoding="utf-8") as fh:
            for line_no, line in enumerate(fh, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    skipped += 1
                    continue
                if not isinstance(rec, dict):
                    skipped += 1
                    continue

                key = rec.get("key")
                payload = rec.get("payload", "")
                headers_raw = rec.get("headers")

                # Normalize types
                key_bytes = None if key in (None, "") else str(key).encode("utf-8")

                if isinstance(payload, bytes):
                    value_bytes = payload
                elif isinstance(payload, str):
                    value_bytes = payload.encode("utf-8")
                else:
                    # If payload is not a string, serialize back to JSON
                    value_bytes = json.dumps(payload, ensure_ascii=False).encode("utf-8")

                headers = parse_headers(headers_raw)

                if args.dry_run:
                    print(f"#{line_no} key_len={0 if key_bytes is None else len(key_bytes)} "
                          f"hdrs={len(headers)} value_len={len(value_bytes)}")
                    continue

                try:
                    p.produce(
                        topic=topic_name,
                        key=key_bytes,
                        value=value_bytes,
                        headers=headers,
                        on_delivery=lambda err, msg: print(f"!! delivery failed key={msg.key()} error={err}", file=sys.stderr) if err else None,
                    )
                    sent += 1
                except BufferError:
                    p.poll(0)
                    p.produce(
                        topic=topic_name,
                        key=key_bytes,
                        value=value_bytes,
                        headers=headers,
                        on_delivery=lambda err, msg: print(f"!! delivery failed key={msg.key()} error={err}", file=sys.stderr) if err else None,
                    )
                    sent += 1

                p.poll(0)

        print(f"   Sent {sent} messages, skipped {skipped} malformed lines")
        total_sent += sent
        total_skipped += skipped

    p.flush()
    print(f"\nTotal: Replayed {total_sent} messages; skipped {total_skipped} malformed lines.")

if __name__ == "__main__":
    main()