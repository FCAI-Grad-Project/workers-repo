import { Worker, Queue } from "bullmq";
import admin from "firebase-admin";
import { DateTime } from "luxon";

// ── Types ────────────────────────────────────────────────────────────────────

type Meal = "breakfast" | "lunch" | "dinner";

interface WaterPreferences {
  enabled: boolean; // false → clear water schedule
  goal_ml: number;
  cup_size_ml: number;
}

interface PreferencesMessage {
  user_id: string;
  time_zone: string;
  meals: Array<{ meal: Meal; time: string }>; // [] → clear meal schedules
  water?: WaterPreferences; // absent on old-format messages → treated as disabled
}

interface MealSendMessage {
  kind?: "meal"; // absent on jobs queued before water support existed
  user_id: string;
  meal: Meal;
}

interface WaterSendMessage {
  kind: "water";
  user_id: string;
  cup_size_ml: number;
}

type SendMessage = MealSendMessage | WaterSendMessage;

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

const ALL_MEALS: Meal[] = ["breakfast", "lunch", "dinner"];

const MEAL_COPY: Record<Meal, { title: string; body: string }> = {
  breakfast: {
    title: "Breakfast Reminder",
    body: "Time to log your breakfast!",
  },
  lunch: { title: "Lunch Reminder", body: "Time to log your lunch!" },
  dinner: { title: "Dinner Reminder", body: "Time to log your dinner!" },
};

// Water reminders (one per cup, cups = goal_ml / cup_size_ml) are spread
// evenly across this waking window in the user's timezone.
const WATER_WINDOW_START_HOUR = 8; // 08:00
const WATER_WINDOW_MINUTES = 14 * 60; // 08:00 → 22:00
const MAX_WATER_REMINDERS = 24;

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
      "x-internal-api-key": API_KEY!,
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

// Returns ms until the next occurrence of hour:minute (minute may be
// fractional) in the given timezone, or null if the timezone is invalid.
function ms_until_next_at(
  time_zone: string,
  hour: number,
  minute: number,
): number | null {
  const now = DateTime.now().setZone(time_zone);
  if (!now.isValid) return null;
  let target = now.startOf("day").plus({ hours: hour, minutes: minute });
  if (target <= now) target = target.plus({ days: 1 });
  return Math.max(1, Math.floor(target.toMillis() - Date.now()));
}

// Same, for an "HH:MM" string; null if the time string or timezone is invalid
// (caller should skip that meal).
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
  return ms_until_next_at(time_zone, hour, minute);
}

// The daily re-publish fires 5 minutes after midnight in the user's timezone.
function reschedule_target(time_zone: string): DateTime {
  const now = DateTime.now().setZone(time_zone);
  const base = now.isValid ? now : DateTime.now();
  return base.plus({ days: 1 }).startOf("day").plus({ minutes: 5 });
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

// ── Job ids & clearing ────────────────────────────────────────────────────────

const meal_job_id = (user_id: string, meal: Meal) => `meal:${user_id}:${meal}`;
const water_job_id = (user_id: string, i: number) => `water:${user_id}:${i}`;

// Each preferences message is the full desired state for a user, so drop
// everything previously scheduled before re-adding (this is also how
// meals=[] / water.enabled=false cancel pending reminders). Send jobs have
// deterministic ids; pending pref reschedules are found by scanning, which
// also cleans up duplicate daily loops accumulated before ids existed.
async function clear_user_jobs(
  user_id: string,
  current_job_id?: string,
): Promise<void> {
  const send_ids = [
    ...ALL_MEALS.map((m) => meal_job_id(user_id, m)),
    ...Array.from({ length: MAX_WATER_REMINDERS }, (_, i) =>
      water_job_id(user_id, i),
    ),
  ];
  await Promise.all(send_ids.map((id) => sendQueue.remove(id)));

  const pending = await prefQueue.getJobs(["delayed", "waiting"]);
  await Promise.all(
    pending
      .filter(
        (j) =>
          j.id !== current_job_id &&
          (j.data as PreferencesMessage)?.user_id === user_id,
      )
      .map((j) => j.remove().catch(() => {})),
  );
}

// ── FCM push (shared by send + notify workers) ───────────────────────────────

async function push_to_user(
  ctx: string,
  user_id: string,
  title: string,
  body: string,
  data?: Record<string, string>,
): Promise<void> {
  const tokens = await get_tokens(user_id);
  log(`[${ctx}] Found ${tokens.length} device token(s) for user=${user_id}`);
  if (tokens.length === 0) {
    log(`[${ctx}] No tokens for user=${user_id}, skipping "${title}"`);
    return;
  }

  log(`[${ctx}] Sending FCM multicast to ${tokens.length} token(s) — "${title}"`);
  const response = await messaging().sendEachForMulticast({
    tokens,
    notification: { title, body },
    ...(data && { data }),
  });
  log(
    `[${ctx}] FCM response — success=${response.successCount} failure=${response.failureCount}`,
  );

  const stale = response.responses
    .map((r, i) =>
      r.error?.code === "messaging/registration-token-not-registered"
        ? tokens[i]
        : null,
    )
    .filter((t): t is string => t !== null);

  if (stale.length > 0) {
    log(`[${ctx}] Removing ${stale.length} stale token(s) for user=${user_id}`);
    await delete_stale_tokens(user_id, stale);
  }

  log(
    `[${ctx}] "${title}" sent → user=${user_id} (ok=${response.successCount} stale_removed=${stale.length})`,
  );
}

// ── Workers ───────────────────────────────────────────────────────────────────

new Worker(
  PREF_QUEUE,
  async (job) => {
    const data = job.data as PreferencesMessage;
    const water = data.water;
    const water_on =
      !!water?.enabled && water.goal_ml > 0 && water.cup_size_ml > 0;
    log(
      `[pref] Job ${job.id} received — user=${data.user_id} tz=${data.time_zone} meals=${data.meals.length} water=${water_on ? "on" : "off"}`,
    );

    await clear_user_jobs(data.user_id, job.id);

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
          { kind: "meal", user_id: data.user_id, meal } satisfies SendMessage,
          {
            delay,
            removeOnComplete: true,
            jobId: meal_job_id(data.user_id, meal),
          },
        );
      } catch (err) {
        log(
          `[pref] Failed to queue ${meal} send for user=${data.user_id}: ${err instanceof Error ? err.message : err}`,
        );
      }
    }

    if (water?.enabled && !water_on) {
      log(
        `[pref] Skipping water reminders for user=${data.user_id}: invalid config (goal_ml=${water.goal_ml} cup_size_ml=${water.cup_size_ml})`,
      );
    }
    if (water_on) {
      const cups = Math.min(
        MAX_WATER_REMINDERS,
        Math.max(1, Math.ceil(water.goal_ml / water.cup_size_ml)),
      );
      log(
        `[pref] Queuing ${cups} water reminders for user=${data.user_id} (goal=${water.goal_ml}ml cup=${water.cup_size_ml}ml)`,
      );
      for (let i = 0; i < cups; i++) {
        const minute = Math.round(i * (WATER_WINDOW_MINUTES / cups));
        const delay = ms_until_next_at(
          data.time_zone,
          WATER_WINDOW_START_HOUR,
          minute,
        );
        if (delay === null) {
          log(
            `[pref] Skipping water reminders for user=${data.user_id}: invalid timezone "${data.time_zone}"`,
          );
          break;
        }
        try {
          await sendQueue.add(
            "send",
            {
              kind: "water",
              user_id: data.user_id,
              cup_size_ml: water.cup_size_ml,
            } satisfies SendMessage,
            {
              delay,
              removeOnComplete: true,
              jobId: water_job_id(data.user_id, i),
            },
          );
        } catch (err) {
          log(
            `[pref] Failed to queue water send #${i} for user=${data.user_id}: ${err instanceof Error ? err.message : err}`,
          );
        }
      }
    }

    // Everything is off → schedules are cleared and the daily loop stops here;
    // the publisher sends a fresh message when the user re-enables reminders.
    if (data.meals.length === 0 && !water_on) {
      log(
        `[pref] All reminders disabled for user=${data.user_id} — schedules cleared`,
      );
      return;
    }

    // Re-queue preferences at midnight+5 so tomorrow's cycle is scheduled in
    // Redis, not in memory — survives worker restarts. Always runs, even if some
    // sends above failed to enqueue. The id is date-stamped so simultaneous adds
    // collapse into one loop without ever colliding with this (still-active,
    // hence unremovable) job's own id.
    const target = reschedule_target(data.time_zone);
    const rescheduleDelay = Math.max(1, Math.floor(target.toMillis() - Date.now()));
    log(
      `[pref] Queuing reschedule for user=${data.user_id} in ${(rescheduleDelay / 3600000).toFixed(2)}h`,
    );
    await prefQueue.add("preferences", data, {
      delay: rescheduleDelay,
      removeOnComplete: true,
      jobId: `pref:${data.user_id}:${target.toISODate()}`,
    });

    log(`[pref] Done scheduling reminders for user=${data.user_id}`);
  },
  { connection, concurrency: 20 },
);

new Worker(
  SEND_QUEUE,
  async (job) => {
    const data = job.data as SendMessage;
    const desc = data.kind === "water" ? "water" : `meal=${data.meal}`;
    log(`[send] Job ${job.id} received — user=${data.user_id} ${desc}`);

    try {
      if (data.kind === "water") {
        await push_to_user(
          "send",
          data.user_id,
          "Water Reminder",
          `Time to drink a ${data.cup_size_ml}ml cup of water!`,
          { kind: "water" },
        );
      } else {
        const { title, body } = MEAL_COPY[data.meal];
        await push_to_user("send", data.user_id, title, body, {
          meal: data.meal,
        });
      }
    } catch (err) {
      // Log a clean, contextual message (not the raw stack), then rethrow so the
      // job is still recorded in BullMQ's failed set.
      log(
        `[send] error user=${data.user_id} ${desc}: ${err instanceof Error ? err.message : err}`,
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
      await push_to_user("notify", data.user_id, data.title, data.body, data.data);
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
