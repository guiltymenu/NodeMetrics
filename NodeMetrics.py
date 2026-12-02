import base64
import json
import logging
import os
import signal
import threading
import time

import grpc
from confluent_kafka import Consumer, KafkaError, Producer
from google.protobuf import text_format
from jito_searcher_client.searcher import SearcherInterceptor
from solders.keypair import Keypair

from relay.pb import bundle_pb2, packet_pb2, searcher_pb2, searcher_pb2_grpc

log = logging.getLogger("relay.bundle_relay")

BLOCK_ENGINE = os.environ.get("BLOCK_ENGINE_HOST", "mainnet.block-engine.jito.wtf")
KEYPAIR_PATH = os.environ["JITO_AUTH_KEYPAIR"]
BROKERS = os.environ.get("KAFKA_BROKERS", "localhost:9092")
IN_TOPIC = "signed-bundles"
OUT_TOPIC = "bundle-outcomes"
LOG_EVERY = 500
EXPIRE_AFTER = 45

stop_event = threading.Event()
stats_lock = threading.Lock()
stats = {"sent": 0, "landed": 0, "failed": 0}
pending = {}


def handle_sigterm(signum, frame):
    log.info("got signal %s, shutting down", signum)
    stop_event.set()


def publish_outcome(producer, key, bundle_id, outcome, detail=None):
    payload = {"bundle_id": bundle_id, "outcome": outcome, "detail": detail, "ts": time.time()}
    producer.produce(OUT_TOPIC, key=key, value=json.dumps(payload).encode("utf-8"))
    producer.poll(0)


def build_bundle(raw_txs):
    packets = [packet_pb2.Packet(data=raw, meta=packet_pb2.Meta(size=len(raw))) for raw in raw_txs]
    return bundle_pb2.Bundle(packets=packets)


def results_loop(stub, producer):
    while not stop_event.is_set():
        try:
            stream = stub.SubscribeBundleResults(searcher_pb2.SubscribeBundleResultsRequest())
            for result in stream:
                which = result.WhichOneof("result")
                if which is None or which == "accepted":
                    continue
                with stats_lock:
                    entry = pending.pop(result.bundle_id, None)
                    if entry is None:
                        continue
                    if which in ("processed", "finalized"):
                        stats["landed"] += 1
                    else:
                        stats["failed"] += 1
                outcome = "landed" if which in ("processed", "finalized") else which
                detail = None
                if which in ("rejected", "dropped"):
                    detail = text_format.MessageToString(getattr(result, which), as_one_line=True)
                publish_outcome(producer, entry["key"], result.bundle_id, outcome, detail)
        except grpc.RpcError as e:
            if stop_event.is_set():
                break
            log.warning("bundle results stream broke: %s, resubscribing", e)
            time.sleep(3)


def expire_pending(producer):
    cutoff = time.time() - EXPIRE_AFTER
    expired = []
    with stats_lock:
        for bundle_id, entry in list(pending.items()):
            if entry["sent_at"] < cutoff:
                expired.append((bundle_id, pending.pop(bundle_id)))
                stats["failed"] += 1
    for bundle_id, entry in expired:
        publish_outcome(producer, entry["key"], bundle_id, "expired")


def log_land_rate(consumed):
    with stats_lock:
        sent, landed, failed = stats["sent"], stats["landed"], stats["failed"]
        waiting = len(pending)
    rate = landed / sent if sent else None
    log.info("consumed=%d sent=%d landed=%d failed=%d pending=%d land_rate=%s",
             consumed, sent, landed, failed, waiting,
             "n/a" if rate is None else "%.2f%%" % (rate * 100))


def relay_message(stub, producer, msg):
    key = msg.key()
    try:
        raw_txs = [base64.b64decode(tx) for tx in json.loads(msg.value())]
    except (ValueError, TypeError) as e:
        log.error("bad message at offset %d: %s", msg.offset(), e)
        publish_outcome(producer, key, None, "invalid", str(e))
        return
    if not raw_txs or len(raw_txs) > 5:
        publish_outcome(producer, key, None, "invalid", "bundle has %d txs" % len(raw_txs))
        return
    request = searcher_pb2.SendBundleRequest(bundle=build_bundle(raw_txs))
    with stats_lock:
        try:
            resp = stub.SendBundle(request, timeout=10)
        except grpc.RpcError as e:
            log.error("SendBundle failed: %s %s", e.code(), e.details())
            publish_outcome(producer, key, None, "send_error", e.details())
            return
        pending[resp.uuid] = {"key": key, "sent_at": time.time()}
        stats["sent"] += 1


def run():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    signal.signal(signal.SIGTERM, handle_sigterm)
    signal.signal(signal.SIGINT, handle_sigterm)
    with open(KEYPAIR_PATH) as f:
        keypair = Keypair.from_bytes(bytes(json.load(f)))
    interceptor = SearcherInterceptor(BLOCK_ENGINE, keypair)
    channel = grpc.intercept_channel(
        grpc.secure_channel(BLOCK_ENGINE, grpc.ssl_channel_credentials()), interceptor
    )
    stub = searcher_pb2_grpc.SearcherServiceStub(channel)

    producer = Producer({"bootstrap.servers": BROKERS, "linger.ms": 20})
    consumer = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": os.environ.get("KAFKA_GROUP_ID", "bundle-relay"),
        "enable.auto.commit": False,
        "auto.offset.reset": "latest",
    })
    consumer.subscribe([IN_TOPIC])
    results_thread = threading.Thread(target=results_loop, args=(stub, producer), daemon=True)
    results_thread.start()
    consumed = 0
    try:
        while not stop_event.is_set():
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("consumer error: %s", msg.error())
                continue
            relay_message(stub, producer, msg)
            consumer.commit(message=msg, asynchronous=True)
            consumed += 1
            if consumed % LOG_EVERY == 0:
                expire_pending(producer)
                log_land_rate(consumed)
    finally:
        consumer.close()
        log_land_rate(consumed)
        producer.flush(10)
        channel.close()


if __name__ == "__main__":
    run()
