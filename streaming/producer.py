import json
import logging
import signal
import sys
from datetime import datetime, timezone

import websocket
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC           = "crypto_trades"
SYMBOLS         = ["BTC-USD", "ETH-USD", "SOL-USD"]
STREAM_URL      = "wss://advanced-trade-ws.coinbase.com"

# ── Kafka setup ───────────────────────────────────────────────────────────────
def create_topic(bootstrap: str, topic: str) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = admin.list_topics(timeout=5).topics
    if topic not in existing:
        fs = admin.create_topics([
            NewTopic(topic, num_partitions=3, replication_factor=1)
        ])
        for t, f in fs.items():
            try:
                f.result()
                log.info("Created topic: %s", t)
            except Exception as e:
                log.warning("Topic creation: %s", e)


def make_producer(bootstrap: str) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap,
        "linger.ms": 10,
        "compression.type": "lz4",
        "acks": "1",
    })


def delivery_report(err, msg):
    if err:
        log.error("Delivery failed: %s", err)


# ── Message transform ─────────────────────────────────────────────────────────
def parse_trade(event: dict) -> dict | None:
    """
    Coinbase Advanced Trade WebSocket trade event structure:
    {
      "channel": "market_trades",
      "events": [{
        "type": "update",
        "trades": [{
          "trade_id": "...",
          "product_id": "BTC-USD",
          "price": "69420.50",
          "size": "0.00145",
          "side": "BUY" or "SELL",
          "time": "2026-04-06T18:22:27.123Z"
        }]
      }]
    }
    """
    if event.get("channel") != "market_trades":
        return None
    trades = []
    for ev in event.get("events", []):
        for t in ev.get("trades", []):
            trades.append({
                "event_time":  t["time"],
                "symbol":      t["product_id"],
                "trade_id":    t["trade_id"],
                "price":       float(t["price"]),
                "quantity":    float(t["size"]),
                "side":        t["side"].lower(),
                "ingested_at": datetime.now(tz=timezone.utc).isoformat(),
            })
    return trades if trades else None


# ── WebSocket callbacks ───────────────────────────────────────────────────────
producer: Producer | None = None


def on_open(ws):
    log.info("WebSocket connected. Subscribing to: %s", SYMBOLS)
    subscribe_msg = {
        "type": "subscribe",
        "product_ids": SYMBOLS,
        "channel": "market_trades",
    }
    ws.send(json.dumps(subscribe_msg))


def on_message(ws, message):
    raw    = json.loads(message)
    trades = parse_trade(raw)
    if not trades:
        return
    for trade in trades:
        producer.produce(
            topic=TOPIC,
            key=trade["symbol"].encode(),
            value=json.dumps(trade).encode(),
            on_delivery=delivery_report,
        )
        producer.poll(0)
        log.info(
            "→ %s  %s  price=%.2f  qty=%.5f  [%s]",
            trade["symbol"], trade["side"],
            trade["price"],  trade["quantity"],
            trade["event_time"],
        )


def on_error(ws, error):
    log.error("WebSocket error: %s", error)


def on_close(ws, code, msg):
    log.info("WebSocket closed: %s %s", code, msg)
    if producer:
        producer.flush()


# ── Graceful shutdown ─────────────────────────────────────────────────────────
def shutdown(sig, frame):
    log.info("Shutting down...")
    if producer:
        producer.flush()
    sys.exit(0)


# ── Entry point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    signal.signal(signal.SIGINT,  shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    create_topic(KAFKA_BOOTSTRAP, TOPIC)
    producer = make_producer(KAFKA_BOOTSTRAP)

    ws_app = websocket.WebSocketApp(
        STREAM_URL,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
    )

    log.info("Connecting to Coinbase stream...")
    ws_app.run_forever(ping_interval=30, ping_timeout=10)