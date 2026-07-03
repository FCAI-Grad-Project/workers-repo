# workers-repo

## Testing

Every worker has a unit test suite. All external services (RabbitMQ, Redis,
Mailtrap, FCM, object storage, ML models) are mocked, so tests run in
seconds with no containers.

One-time setup:

```sh
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
cd workers/reminders && bun install
```

Run everything:

```sh
./run-tests.sh
```

Or a single worker:

```sh
.venv/bin/pytest workers/email_sender
.venv/bin/pytest workers/public_meal_approval
cd workers/reminders && bun test
```
