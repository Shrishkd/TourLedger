#!/usr/bin/env bash
# Creates TourLedger business topics. Idempotent (--if-not-exists), safe to re-run.
#
# Conventions (see docs/event-catalogue.md):
#   tourledger.<bounded-context>.<events|commands>
#   12 partitions  -> up to 12 parallel consumers per group; divisible by 1,2,3,4,6 for even scaling
#   RF 3, min ISR 2 -> survive one broker loss with zero acknowledged-data loss (producers use acks=all)
#   key = bookingId -> total order of all messages for one booking
#
# Retry / dead-letter topics are created by each consuming service (Phase 3), because they are
# per consumer group: one bad message for ledger-service must not block notification-service.
set -euo pipefail

BOOTSTRAP="${BOOTSTRAP_SERVERS:-kafka-1:9092}"
KT=/opt/kafka/bin/kafka-topics.sh
SEVEN_DAYS=$((7 * 24 * 60 * 60 * 1000))
THIRTY_DAYS=$((30 * 24 * 60 * 60 * 1000))

create() {
  local topic=$1 partitions=$2 retention=$3
  echo ">> ${topic} (partitions=${partitions}, retention.ms=${retention})"
  "$KT" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$topic" \
    --partitions "$partitions" \
    --replication-factor 3 \
    --config min.insync.replicas=2 \
    --config retention.ms="$retention" \
    --config cleanup.policy=delete
}

echo "Waiting for Kafka at ${BOOTSTRAP} ..."
for i in $(seq 1 30); do
  if "$KT" --bootstrap-server "$BOOTSTRAP" --list > /dev/null 2>&1; then break; fi
  sleep 2
done

create tourledger.booking.events   12 "$SEVEN_DAYS"
create tourledger.payment.commands 12 "$SEVEN_DAYS"
create tourledger.payment.events   12 "$SEVEN_DAYS"
create tourledger.ledger.events     6 "$THIRTY_DAYS"

echo "Topics now present:"
"$KT" --bootstrap-server "$BOOTSTRAP" --list | grep '^tourledger\.' || true
