import { Worker, Queue } from "bullmq";
import admin from "firebase-admin";
import { DateTime } from "luxon";

// ── Types ────────────────────────────────────────────────────────────────────

type Meal = "breakfast" | "lunch" | "dinner";

interface PreferencesMessage {
  user_id: string;
  time_zone: string;
  meals: Array<{ meal: Meal; time: string }>; // only meals with reminder enabled
}

interface SendMessage {
  user_id: string;
  meal: Meal;
}

interface NotificationMessage {
  user_id: string;
  title: string;
  body: string;
  data?: Record<string, string>;
}

type GetTokensResponse = {
  success: boolean;
  statusCode: number;
  data: {
    tokens: string[];
  };
  timestamp: string;
};

// ── Constants ────────────────────────────────────────────────────────────────

const PREF_QUEUE = "reminder-preferences";
const SEND_QUEUE = "reminder-send";
const NOTIFY_QUEUE = "notification-send";

const MEAL_COPY: Record<Meal, { title: string; body: string }> = {
  breakfast: {
    title: "Breakfast Reminder",
    body: "Time to log your breakfast!",
  },
  lunch: { title: "Lunch Reminder", body: "Time to log your lunch!" },
  dinner: { title: "Dinner Reminder", body: "Time to log your dinner!" },
};

// ── Firebase ─────────────────────────────────────────────────────────────────

let fcm_ready = false;

function messaging(): admin.messaging.Messaging {
  if (!fcm_ready) {
    admin.initializeApp({ credential: admin.credential.applicationDefault() });
    fcm_ready = true;
  }
  return admin.messaging();
}

// ── Internal API (device tokens) ──────────────────────────────────────────────

const API_BASE = (
  process.env.INTERNAL_API_BASE_URL ?? "http://api:3000/api/internal/devices"
).replace(/\/+$/, "");
const API_KEY = process.env.INTERNAL_API_KEY;

if (!API_KEY) {
  throw new Error("INTERNAL_API_KEY is not set");
}

function tokens_url(user_id: string): string {
  return `${API_BASE}/tokens/${encodeURIComponent(user_id)}`;
}

async function get_tokens(user_id: string): Promise<string[]> {
  log(`[INTERNAL_API_CALL] get ${user_id} FCM device tokens`);
  const res = await fetch(tokens_url(user_id), {
    headers: { "x-internal-api-key": API_KEY! },
  });
  if (!res.ok) {
    throw new Error(
      `get_tokens failed for user=${user_id}: ${res.status} ${res.statusText}`,
    );
  }
  const body = (await res.json()) as GetTokensResponse;

  if (!body?.data?.tokens || !Array.isArray(body.data.tokens)) {
    throw new Error("Invalid tokens response");
  }

  return body.data.tokens;
}

async function delete_stale_tokens(
  user_id: string,
  tokens: string[],
): Promise<void> {
  const res = await fetch(tokens_url(user_id), {
    method: "DELETE",
    headers: {
      "x-internal-api-key": API_KEY,
      "content-type": "application/json",
    },
    body: JSON.stringify({ tokens }),
  });
  if (!res.ok) {
    throw new Error(
      `delete_stale_tokens failed for user=${user_id}: ${res.status} ${res.statusText}`,
    );
  }
}

// ── Timing ───────────────────────────────────────────────────────────────────

// Returns ms until the next occurrence of HH:MM in the given timezone, or null if
// the time string / timezone is invalid (caller should skip that meal).
function ms_until_next(time_zone: string, time_str: string): number | null {
  const parts = time_str.split(":");
  const hour = Number(parts[0]);
  const minute = Number(parts[1]);
  if (
    !Number.isInteger(hour) ||
    !Number.isInteger(minute) ||
    hour < 0 ||
    hour > 23 ||
    minute < 0 ||
    minute > 59
  ) {
    return null;
  }
  const now = DateTime.now().setZone(time_zone);
  if (!now.isValid) return null;
  let target = now.set({ hour, minute, second: 0, millisecond: 0 });
  if (target <= now) target = target.plus({ days: 1 });
  return Math.max(1, Math.floor(target.toMillis() - Date.now()));
}

// Schedule the daily re-publish 5 minutes after midnight in the user's timezone
function ms_until_reschedule(time_zone: string): number {
  const now = DateTime.now().setZone(time_zone);
  const target = now.plus({ days: 1 }).startOf("day").plus({ minutes: 5 });
  return Math.max(1, Math.floor(target.toMillis() - Date.now()));
}

// ── Redis connection ──────────────────────────────────────────────────────────

const connection = {
  host: process.env.REDIS_HOST ?? "redis",
  port: Number(process.env.REDIS_PORT ?? "6379"),
};

function log(msg: string) {
  console.log(`[${new Date().toISOString()}] ${msg}`);
}

// ── Queues (for publishing delayed jobs) ─────────────────────────────────────

const sendQueue = new Queue(SEND_QUEUE, { connection });
const prefQueue = new Queue(PREF_QUEUE, { connection });

// ── Workers ───────────────────────────────────────────────────────────────────

new Worker(
  PREF_QUEUE,
  async (job) => {
    const data = job.data as PreferencesMessage;
    log(
      `[pref] Job ${job.id} received — user=${data.user_id} tz=${data.time_zone} meals=${data.meals.length}`,
    );

    // Schedule each meal independently — one bad meal must not abort the loop or
    // prevent the daily reschedule below (otherwise the user silently stops getting
    // reminders forever).
    for (const { meal, time } of data.meals) {
      const delay = ms_until_next(data.time_zone, time);
      if (delay === null) {
        log(
          `[pref] Skipping ${meal} for user=${data.user_id}: invalid time/timezone (time="${time}" tz="${data.time_zone}")`,
        );
        continue;
      }
      try {
        log(
          `[pref] Queuing ${meal} send for user=${data.user_id} at ${time} (delay=${delay}ms / ${(delay / 60000).toFixed(1)}min)`,
        );
        await sendQueue.add(
          "send",
          { user_id: data.user_id, meal } satisfies SendMessage,
          { delay, removeOnComplete: true },
        );
      } catch (err) {
        log(
          `[pref] Failed to queue ${meal} send for user=${data.user_id}: ${err instanceof Error ? err.message : err}`,
        );
      }
    }

    // Re-queue preferences at midnight+5 so tomorrow's cycle is scheduled in
    // Redis, not in memory — survives worker restarts. Always runs, even if some
    // sends above failed to enqueue.
    const rescheduleDelay = ms_until_reschedule(data.time_zone);
    log(
      `[pref] Queuing reschedule for user=${data.user_id} in ${(rescheduleDelay / 3600000).toFixed(2)}h`,
    );
    await prefQueue.add("preferences", data, {
      delay: rescheduleDelay,
      removeOnComplete: true,
    });

    log(`[pref] Done scheduling reminders for user=${data.user_id}`);
  },
  { connection, concurrency: 20 },
);

new Worker(
  SEND_QUEUE,
  async (job) => {
    const data = job.data as SendMessage;
    log(
      `[send] Job ${job.id} received — user=${data.user_id} meal=${data.meal}`,
    );

    try {
      const tokens = await get_tokens(data.user_id);
      log(
        `[send] Found ${tokens.length} device token(s) for user=${data.user_id}`,
      );
      if (tokens.length === 0) {
        log(
          `[send] No tokens for user=${data.user_id}, skipping ${data.meal} reminder`,
        );
        return;
      }

      const { title, body } = MEAL_COPY[data.meal];
      log(
        `[send] Sending FCM multicast to ${tokens.length} token(s) — "${title}"`,
      );
      const response = await messaging().sendEachForMulticast({
        tokens,
        notification: { title, body },
        data: { meal: data.meal },
      });
      log(
        `[send] FCM response — success=${response.successCount} failure=${response.failureCount}`,
      );

      const stale = response.responses
        .map((r, i) =>
          r.error?.code === "messaging/registration-token-not-registered"
            ? tokens[i]
            : null,
        )
        .filter((t): t is string => t !== null);

      if (stale.length > 0) {
        log(
          `[send] Removing ${stale.length} stale token(s) for user=${data.user_id}`,
        );
        await delete_stale_tokens(data.user_id, stale);
      }

      log(
        `[send] ${data.meal} reminder sent → user=${data.user_id} (ok=${response.successCount} stale_removed=${stale.length})`,
      );
    } catch (err) {
      // Log a clean, contextual message (not the raw stack), then rethrow so the
      // job is still recorded in BullMQ's failed set.
      log(
        `[send] error user=${data.user_id} meal=${data.meal}: ${err instanceof Error ? err.message : err}`,
      );
      throw err;
    }
  },
  { connection, concurrency: 20 },
);

new Worker(
  NOTIFY_QUEUE,
  async (job) => {
    const data = job.data as NotificationMessage;
    log(
      `[notify] Job ${job.id} received — user=${data.user_id} title="${data.title}"`,
    );

    try {
      const tokens = await get_tokens(data.user_id);
      log(
        `[notify] Found ${tokens.length} device token(s) for user=${data.user_id}`,
      );
      if (tokens.length === 0) {
        log(
          `[notify] No tokens for user=${data.user_id}, skipping notification "${data.title}"`,
        );
        return;
      }

      log(
        `[notify] Sending FCM multicast to ${tokens.length} token(s) — "${data.title}"`,
      );
      const response = await messaging().sendEachForMulticast({
        tokens,
        notification: { title: data.title, body: data.body },
        ...(data.data && { data: data.data }),
      });
      log(
        `[notify] FCM response — success=${response.successCount} failure=${response.failureCount}`,
      );

      const stale = response.responses
        .map((r, i) =>
          r.error?.code === "messaging/registration-token-not-registered"
            ? tokens[i]
            : null,
        )
        .filter((t): t is string => t !== null);

      if (stale.length > 0) {
        log(
          `[notify] Removing ${stale.length} stale token(s) for user=${data.user_id}`,
        );
        await delete_stale_tokens(data.user_id, stale);
      }

      log(
        `[notify] Notification "${data.title}" sent → user=${data.user_id} (ok=${response.successCount} stale_removed=${stale.length})`,
      );
    } catch (err) {
      log(
        `[notify] error user=${data.user_id} title="${data.title}": ${err instanceof Error ? err.message : err}`,
      );
      throw err;
    }
  },
  { connection, concurrency: 20 },
);

log(`Reminder worker ready — redis=${connection.host}:${connection.port}`);
