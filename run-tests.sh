#!/usr/bin/env bash
# Run every worker's test suite. All external services (RabbitMQ, Redis,
# Mailtrap, FCM, object storage, ML models) are mocked — no containers needed.
#
# One-time setup:
#   python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
#   (cd workers/reminders && bun install)
#
# NOTE: the two Python suites must be run as separate pytest invocations
# (as done here) — both workers define a top-level `consumer` module, so a
# single combined run would collide on the module name.
set -uo pipefail
cd "$(dirname "$0")"

PYTEST=".venv/bin/pytest"
if [[ ! -x "$PYTEST" ]]; then
  echo "error: .venv not found — run: python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt" >&2
  exit 1
fi

failed=0

run() {
  echo
  echo "── $1 ─────────────────────────────────────────────"
  shift
  "$@" || failed=1
}

run "email_sender (pytest)" "$PYTEST" -q workers/email_sender --rootdir=workers/email_sender
run "public_meal_approval (pytest)" "$PYTEST" -q workers/public_meal_approval --rootdir=workers/public_meal_approval
run "reminders (bun test)" bash -c 'cd workers/reminders && bun test'

echo
if [[ $failed -ne 0 ]]; then
  echo "✗ Some worker test suites FAILED"
  exit 1
fi
echo "✓ All worker test suites passed"
