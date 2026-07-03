/**
 * Unit tests for the reminders worker. bullmq and firebase-admin are mocked
 * before importing consumer.ts; the Worker mock captures each queue's job
 * processor so tests can invoke them directly. The clock is frozen with
 * setSystemTime so scheduling delays are exact.
 */

import { beforeEach, expect, mock, setSystemTime, test } from "bun:test";

process.env.INTERNAL_API_KEY = "test-key";

// ── bullmq mock: capture queues and worker processors ────────────────────────

type Processor = (job: { id?: string; data: unknown }) => Promise<void>;

const queues = new Map<string, FakeQueue>();
const processors = new Map<string, Processor>();

class FakeQueue {
  name: string;
  add = mock(async () => ({}));
  remove = mock(async () => {});
  getJobs = mock(async (): Promise<any[]> => []);
  constructor(name: string) {
    this.name = name;
    queues.set(name, this);
  }
}

class FakeWorker {
  constructor(name: string, processor: Processor, _opts: unknown) {
    processors.set(name, processor);
  }
}

mock.module("bullmq", () => ({ Queue: FakeQueue, Worker: FakeWorker }));

// ── firebase-admin mock ──────────────────────────────────────────────────────

const sendEachForMulticast = mock(async (message: { tokens: string[] }) => ({
  successCount: message.tokens.length,
  failureCount: 0,
  responses: message.tokens.map(() => ({})),
}));

mock.module("firebase-admin", () => ({
  default: {
    credential: { applicationDefault: () => ({}) },
    initializeApp: () => {},
    messaging: () => ({ sendEachForMulticast }),
  },
}));

// ── fetch mock (internal device-tokens API) ──────────────────────────────────

function json_response(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status });
}

function tokens_response(tokens: string[]): Response {
  return json_response({
    success: true,
    statusCode: 200,
    data: { tokens },
    timestamp: "",
  });
}

const fetch_mock = mock(async (_url: string | URL | Request, _init?: RequestInit) =>
  tokens_response([]),
);
globalThis.fetch = fetch_mock as unknown as typeof fetch;

// Import after all mocks are registered — this wires the workers.
await import("./consumer.ts");

const prefQueue = queues.get("reminder-preferences")!;
const sendQueue = queues.get("reminder-send")!;
const pref = processors.get("reminder-preferences")!;
const send = processors.get("reminder-send")!;
const notify = processors.get("notification-send")!;

// Frozen "now": 2026-07-03 10:00 UTC.
const NOW = new Date("2026-07-03T10:00:00Z");

beforeEach(() => {
  setSystemTime(NOW);
  prefQueue.add.mockClear();
  prefQueue.getJobs.mockClear();
  prefQueue.getJobs.mockResolvedValue([]);
  sendQueue.add.mockClear();
  sendQueue.remove.mockClear();
  sendEachForMulticast.mockClear();
  sendEachForMulticast.mockImplementation(async (message: { tokens: string[] }) => ({
    successCount: message.tokens.length,
    failureCount: 0,
    responses: message.tokens.map(() => ({})),
  }));
  fetch_mock.mockClear();
  fetch_mock.mockImplementation(async () => tokens_response([]));
});

function send_adds(): Array<{ data: any; opts: any }> {
  return sendQueue.add.mock.calls.map(([, data, opts]: any[]) => ({ data, opts }));
}

const HOUR = 3_600_000;

// ── preferences worker: meals ────────────────────────────────────────────────

test("schedules each meal at the next occurrence of its local time", async () => {
  await pref({
    id: "job-1",
    data: {
      user_id: "u1",
      time_zone: "UTC",
      meals: [
        { meal: "lunch", time: "12:00" }, // 2h from frozen now
        { meal: "breakfast", time: "08:00" }, // already past → tomorrow, 22h
      ],
    },
  });

  const adds = send_adds();
  expect(adds).toHaveLength(2);
  const lunch = adds.find((a) => a.data.meal === "lunch")!;
  expect(lunch.data).toEqual({ kind: "meal", user_id: "u1", meal: "lunch" });
  expect(lunch.opts.jobId).toBe("meal:u1:lunch");
  expect(lunch.opts.delay).toBe(2 * HOUR);
  const breakfast = adds.find((a) => a.data.meal === "breakfast")!;
  expect(breakfast.opts.delay).toBe(22 * HOUR);
});

test("clears all previously scheduled jobs before re-adding", async () => {
  await pref({
    id: "job-1",
    data: { user_id: "u1", time_zone: "UTC", meals: [] },
  });

  // 3 meal ids + 24 water slot ids
  expect(sendQueue.remove).toHaveBeenCalledTimes(27);
  expect(sendQueue.remove).toHaveBeenCalledWith("meal:u1:lunch");
  expect(sendQueue.remove).toHaveBeenCalledWith("water:u1:23");
});

test("removes pending pref reschedules for the user but not its own job", async () => {
  const own = { id: "job-1", data: { user_id: "u1" }, remove: mock(async () => {}) };
  const stale = { id: "old", data: { user_id: "u1" }, remove: mock(async () => {}) };
  const other = { id: "x", data: { user_id: "u2" }, remove: mock(async () => {}) };
  prefQueue.getJobs.mockResolvedValue([own, stale, other]);

  await pref({ id: "job-1", data: { user_id: "u1", time_zone: "UTC", meals: [] } });

  expect(stale.remove).toHaveBeenCalled();
  expect(own.remove).not.toHaveBeenCalled();
  expect(other.remove).not.toHaveBeenCalled();
});

test("skips a meal with an invalid time but still schedules the rest", async () => {
  await pref({
    id: "job-1",
    data: {
      user_id: "u1",
      time_zone: "UTC",
      meals: [
        { meal: "breakfast", time: "25:99" },
        { meal: "dinner", time: "19:00" },
      ],
    },
  });

  const adds = send_adds();
  expect(adds.filter((a) => a.data.kind === "meal")).toHaveLength(1);
  expect(adds[0].data.meal).toBe("dinner");
});

test("invalid timezone schedules nothing but still queues the daily loop", async () => {
  await pref({
    id: "job-1",
    data: {
      user_id: "u1",
      time_zone: "Not/AZone",
      meals: [{ meal: "lunch", time: "12:00" }],
    },
  });

  expect(send_adds()).toHaveLength(0);
  expect(prefQueue.add).toHaveBeenCalledTimes(1); // daily reschedule survives
});

// ── preferences worker: water ────────────────────────────────────────────────

test("spreads water reminders across the waking window", async () => {
  await pref({
    id: "job-1",
    data: {
      user_id: "u1",
      time_zone: "UTC",
      meals: [],
      water: { enabled: true, goal_ml: 2000, cup_size_ml: 500 },
    },
  });

  const adds = send_adds();
  expect(adds).toHaveLength(4); // ceil(2000/500) cups
  expect(adds.map((a) => a.opts.jobId)).toEqual([
    "water:u1:0",
    "water:u1:1",
    "water:u1:2",
    "water:u1:3",
  ]);
  for (const add of adds) {
    expect(add.data).toEqual({ kind: "water", user_id: "u1", cup_size_ml: 500 });
    expect(add.opts.delay).toBeGreaterThan(0);
  }
  // Second cup: window start 08:00 + 210min = 11:30 → 1.5h from frozen 10:00.
  expect(adds[1].opts.delay).toBe(1.5 * HOUR);
});

test("caps water reminders at the maximum", async () => {
  await pref({
    id: "job-1",
    data: {
      user_id: "u1",
      time_zone: "UTC",
      meals: [],
      water: { enabled: true, goal_ml: 100_000, cup_size_ml: 100 },
    },
  });

  expect(send_adds()).toHaveLength(24);
});

test("invalid water config schedules no water reminders", async () => {
  await pref({
    id: "job-1",
    data: {
      user_id: "u1",
      time_zone: "UTC",
      meals: [{ meal: "lunch", time: "12:00" }],
      water: { enabled: true, goal_ml: 0, cup_size_ml: 0 },
    },
  });

  expect(send_adds().filter((a) => a.data.kind === "water")).toHaveLength(0);
});

// ── preferences worker: daily loop ───────────────────────────────────────────

test("requeues preferences at midnight+5 with a date-stamped job id", async () => {
  const data = {
    user_id: "u1",
    time_zone: "UTC",
    meals: [{ meal: "lunch", time: "12:00" }],
  };

  await pref({ id: "job-1", data });

  expect(prefQueue.add).toHaveBeenCalledTimes(1);
  const [, requeued, opts] = prefQueue.add.mock.calls[0] as any[];
  expect(requeued).toEqual(data);
  expect(opts.jobId).toBe("pref:u1:2026-07-04");
  expect(opts.delay).toBe(14 * HOUR + 5 * 60_000); // 10:00 → next 00:05 UTC
});

test("everything disabled → clears schedules and stops the daily loop", async () => {
  await pref({
    id: "job-1",
    data: {
      user_id: "u1",
      time_zone: "UTC",
      meals: [],
      water: { enabled: false, goal_ml: 2000, cup_size_ml: 250 },
    },
  });

  expect(send_adds()).toHaveLength(0);
  expect(prefQueue.add).not.toHaveBeenCalled();
});

// ── send worker ──────────────────────────────────────────────────────────────

test("meal reminder sends FCM to all device tokens", async () => {
  fetch_mock.mockImplementation(async () => tokens_response(["t1", "t2"]));

  await send({ id: "s1", data: { kind: "meal", user_id: "u1", meal: "lunch" } });

  expect(sendEachForMulticast).toHaveBeenCalledTimes(1);
  const [message] = sendEachForMulticast.mock.calls[0] as any[];
  expect(message.tokens).toEqual(["t1", "t2"]);
  expect(message.notification.title).toBe("Lunch Reminder");
  expect(message.data).toEqual({ meal: "lunch" });
});

test("legacy meal job without kind field still sends", async () => {
  fetch_mock.mockImplementation(async () => tokens_response(["t1"]));

  await send({ id: "s1", data: { user_id: "u1", meal: "breakfast" } });

  const [message] = sendEachForMulticast.mock.calls[0] as any[];
  expect(message.notification.title).toBe("Breakfast Reminder");
});

test("water reminder mentions the cup size", async () => {
  fetch_mock.mockImplementation(async () => tokens_response(["t1"]));

  await send({ id: "s1", data: { kind: "water", user_id: "u1", cup_size_ml: 300 } });

  const [message] = sendEachForMulticast.mock.calls[0] as any[];
  expect(message.notification.title).toBe("Water Reminder");
  expect(message.notification.body).toContain("300ml");
});

test("no device tokens → skips FCM entirely", async () => {
  await send({ id: "s1", data: { kind: "meal", user_id: "u1", meal: "lunch" } });

  expect(sendEachForMulticast).not.toHaveBeenCalled();
});

test("unregistered tokens are deleted via the internal API", async () => {
  const requests: Array<{ url: string; init?: RequestInit }> = [];
  fetch_mock.mockImplementation(async (url: any, init?: RequestInit) => {
    requests.push({ url: String(url), init });
    return init?.method === "DELETE" ? json_response({}) : tokens_response(["t1", "t2"]);
  });
  sendEachForMulticast.mockResolvedValue({
    successCount: 1,
    failureCount: 1,
    responses: [
      { error: { code: "messaging/registration-token-not-registered" } },
      {},
    ],
  } as any);

  await send({ id: "s1", data: { kind: "meal", user_id: "u1", meal: "dinner" } });

  const deletion = requests.find((r) => r.init?.method === "DELETE")!;
  expect(deletion).toBeDefined();
  expect(JSON.parse(deletion.init!.body as string)).toEqual({ tokens: ["t1"] });
  expect(deletion.init!.headers).toMatchObject({ "x-internal-api-key": "test-key" });
});

test("token API failure makes the job fail (so BullMQ records it)", async () => {
  fetch_mock.mockImplementation(async () => json_response({}, 500));

  await expect(
    send({ id: "s1", data: { kind: "meal", user_id: "u1", meal: "lunch" } }),
  ).rejects.toThrow("get_tokens failed");
});

test("malformed tokens response makes the job fail", async () => {
  fetch_mock.mockImplementation(async () => json_response({ nope: true }));

  await expect(
    send({ id: "s1", data: { kind: "meal", user_id: "u1", meal: "lunch" } }),
  ).rejects.toThrow("Invalid tokens response");
});

// ── notify worker ────────────────────────────────────────────────────────────

test("notification jobs pass title, body and data through", async () => {
  fetch_mock.mockImplementation(async () => tokens_response(["t1"]));

  await notify({
    id: "n1",
    data: {
      user_id: "u1",
      title: "Goal reached",
      body: "You hit your protein goal!",
      data: { screen: "progress" },
    },
  });

  const [message] = sendEachForMulticast.mock.calls[0] as any[];
  expect(message.notification).toEqual({
    title: "Goal reached",
    body: "You hit your protein goal!",
  });
  expect(message.data).toEqual({ screen: "progress" });
});

test("FCM failure in notify propagates so the job is marked failed", async () => {
  fetch_mock.mockImplementation(async () => tokens_response(["t1"]));
  sendEachForMulticast.mockRejectedValue(new Error("fcm unavailable"));

  await expect(
    notify({ id: "n1", data: { user_id: "u1", title: "T", body: "B" } }),
  ).rejects.toThrow("fcm unavailable");
});
