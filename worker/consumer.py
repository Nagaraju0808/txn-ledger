"""SQS worker: receive -> process_submission -> delete (only after a stored outcome).

Run:  python -m worker.consumer            (forever, until SIGTERM / SIGINT)
      python -m worker.consumer --once     (one receive call, then exit)
      python -m worker.consumer --max-messages 50

If processing raises an unexpected error the message is NOT deleted: SQS makes it
visible again after the visibility timeout, and after 3 receives it goes to the DLQ.
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime

import boto3

from config.settings import Settings, get_settings
from ledger.anomaly import AnomalyDetector
from ledger.models import COMMITTED, REJECTED, REPLAYED
from ledger.repository import LedgerRepository
from ledger.service import LedgerService

log = logging.getLogger("worker")
FINAL_STATUSES = frozenset({COMMITTED, REPLAYED, REJECTED})


def utc_now() -> datetime:
    return datetime.now(UTC)


def emit_line(line: str) -> None:
    """Print one log line and flush at once.

    Under systemd stdout is a pipe, so Python would buffer lines and the journal
    would get them late and glued together. Flushing keeps one JSON line per message.
    """
    print(line, flush=True)


def build_service(settings: Settings, session: boto3.session.Session | None = None):
    """Wire the real boto3 clients (credentials come from the IAM role on EC2)."""
    session = session or boto3.session.Session(region_name=settings.aws_region)
    ddb = session.client("dynamodb", region_name=settings.aws_region)
    sns = session.client("sns", region_name=settings.aws_region)
    repo = LedgerRepository(ddb, settings, utc_now)
    detector = AnomalyDetector(sns, settings, utc_now, repo)
    return LedgerService(repo, settings, detector, utc_now)


class Consumer:
    def __init__(
        self,
        sqs_client,
        service: LedgerService,
        queue_url: str,
        clock: Callable[[], datetime] = utc_now,
        emit: Callable[[str], None] = emit_line,
        wait_seconds: int = 20,
    ):
        if not queue_url:
            raise ValueError("QUEUE_URL is not set")
        self.sqs = sqs_client
        self.service = service
        self.queue_url = queue_url
        self.clock = clock
        self.emit = emit
        self.wait_seconds = wait_seconds
        self.stopping = False

    def request_stop(self, *_args) -> None:
        """Signal handler: finish the current batch, then exit."""
        self.stopping = True

    def install_signal_handlers(self) -> None:
        signal.signal(signal.SIGTERM, self.request_stop)
        signal.signal(signal.SIGINT, self.request_stop)

    def poll_once(self, max_messages: int = 10) -> list[dict]:
        resp = self.sqs.receive_message(
            QueueUrl=self.queue_url,
            MaxNumberOfMessages=max(1, min(10, max_messages)),
            WaitTimeSeconds=self.wait_seconds,
            VisibilityTimeout=60,
            MessageSystemAttributeNames=["ApproximateReceiveCount"],
        )
        return [self.handle(m) for m in resp.get("Messages", [])]

    def handle(self, message: dict) -> dict:
        started = time.perf_counter()
        record: dict = {
            "message_id": message["MessageId"],
            "receive_count": int(message.get("Attributes", {}).get("ApproximateReceiveCount", 1)),
        }
        try:
            outcome = self.service.process_submission(
                message["MessageId"], message["Body"], self.clock()
            )
            record.update(
                status=outcome.status,
                code=outcome.code.value if outcome.code else None,
                transaction_id=outcome.transaction_id,
            )
            if outcome.status in FINAL_STATUSES:
                self.sqs.delete_message(
                    QueueUrl=self.queue_url, ReceiptHandle=message["ReceiptHandle"]
                )
                record["deleted"] = True
        except Exception as err:  # keep the message: SQS retries, then the DLQ
            log.exception("processing failed for %s", message["MessageId"])
            record.update(
                status="ERROR", code=None, transaction_id=None, error=str(err)[:200], deleted=False
            )
        record["ms"] = round((time.perf_counter() - started) * 1000, 1)
        self.emit(json.dumps(record, sort_keys=True))
        return record

    def run(self, once: bool = False, max_messages: int | None = None) -> int:
        processed = 0
        while not self.stopping:
            remaining = 10 if max_messages is None else max_messages - processed
            if remaining <= 0:
                break
            processed += len(self.poll_once(remaining))
            if once:
                break
        return processed


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="txn-ledger SQS worker")
    p.add_argument("--once", action="store_true", help="one receive call, then exit")
    p.add_argument("--max-messages", type=int, default=None, help="stop after N messages")
    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        stream=sys.stderr,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    settings = get_settings()
    session = boto3.session.Session(region_name=settings.aws_region)
    consumer = Consumer(
        session.client("sqs", region_name=settings.aws_region),
        build_service(settings, session),
        settings.queue_url,
    )
    consumer.install_signal_handlers()
    n = consumer.run(once=args.once, max_messages=args.max_messages)
    log.info("processed %d messages", n)
    return 0


if __name__ == "__main__":
    sys.exit(main())
