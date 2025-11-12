#!/usr/bin/env node

/**
 * QueueCTL - Background Job Queue CLI
 * ------------------------------------
 * A single-file Node.js job queue system for managing background tasks.
 *
 * Features:
 *  ✅ Persistent storage using SQLite
 *  ✅ Multiple worker support
 *  ✅ Automatic retries with exponential backoff
 *  ✅ Dead Letter Queue (DLQ)
 *  ✅ Job timeout handling
 *  ✅ Job output logging
 *
 * Usage examples:
 *  $ node queuectl.js enqueue '{"command":"echo Hello"}'
 *  $ node queuectl.js worker --start --count 2
 *  $ node queuectl.js status
 *
 * Author: Kallepally Sai Kiran
 * For: QueueCTL Internship Assignment
 */

const { Command } = require("commander");
const Database = require("better-sqlite3");
const { exec } = require("child_process");
const { v4: uuidv4 } = require("uuid");
const path = require("path");
const fs = require("fs");

// -----------------------------
// Initialization and DB Setup
// -----------------------------
const DB_PATH = path.resolve(process.cwd(), "queuectl.db");
const LOG_DIR = path.resolve(process.cwd(), "logs");
if (!fs.existsSync(LOG_DIR)) fs.mkdirSync(LOG_DIR, { recursive: true });

const db = new Database(DB_PATH);

function initDb() {
    db.exec(`
    PRAGMA journal_mode = WAL;
    CREATE TABLE IF NOT EXISTS jobs (
      id TEXT PRIMARY KEY,
      command TEXT NOT NULL,
      state TEXT NOT NULL,
      attempts INTEGER NOT NULL DEFAULT 0,
      max_retries INTEGER NOT NULL DEFAULT 3,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL,
      last_error TEXT,
      available_at INTEGER DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS config (
      key TEXT PRIMARY KEY,
      value TEXT
    );
  `);

    const setConf = db.prepare(
        "INSERT OR REPLACE INTO config (key,value) VALUES (?,?)"
    );
    const getConf = db.prepare("SELECT value FROM config WHERE key = ?");
    if (!getConf.get("backoff_base")) setConf.run("backoff_base", "2");
    if (!getConf.get("max_retries")) setConf.run("max_retries", "3");
    if (!getConf.get("timeout_sec")) setConf.run("timeout_sec", "10");
}
initDb();

// -----------------------------
// Helper Functions
// -----------------------------
function nowISO() {
    return new Date().toISOString();
}

function sleep(ms) {
    return new Promise((res) => setTimeout(res, ms));
}

function configGet(key) {
    const row = db.prepare("SELECT value FROM config WHERE key = ?").get(key);
    return row ? row.value : null;
}

function configSet(key, value) {
    db.prepare("INSERT OR REPLACE INTO config (key,value) VALUES (?,?)").run(
        key,
        String(value)
    );
}

// -----------------------------
// Job Management
// -----------------------------
function enqueueJob(raw) {
    let job;
    if (typeof raw === "string") job = JSON.parse(raw);
    else job = raw;

    if (!job.command) throw new Error("Job must include `command`");
    const id = job.id || uuidv4();
    const now = nowISO();
    const max_retries =
        job.max_retries || parseInt(configGet("max_retries") || "3", 10);

    db.prepare(
        `
    INSERT INTO jobs (id,command,state,attempts,max_retries,created_at,updated_at,available_at)
    VALUES (?,?,?,?,?,?,?,?)
  `
    ).run(id, job.command, "pending", 0, max_retries, now, now, 0);

    return id;
}

function listJobs(state) {
    if (state)
        return db
            .prepare("SELECT * FROM jobs WHERE state = ? ORDER BY created_at")
            .all(state);
    return db.prepare("SELECT * FROM jobs ORDER BY created_at").all();
}

function getStatus() {
    const rows = db
        .prepare("SELECT state, COUNT(*) as c FROM jobs GROUP BY state")
        .all();
    const map = {};
    rows.forEach((r) => (map[r.state] = r.c));
    return map;
}

function moveToDead(id, lastError) {
    db.prepare(
        "UPDATE jobs SET state = ?, updated_at = ?, last_error = ? WHERE id = ?"
    ).run("dead", nowISO(), lastError, id);
}

function claimJob() {
    const now_ts = Math.floor(Date.now() / 1000);
    const txn = db.transaction(() => {
        const row = db
            .prepare(
                `
      SELECT * FROM jobs
      WHERE state IN ('pending','failed') AND available_at <= ?
      ORDER BY created_at LIMIT 1
    `
            )
            .get(now_ts);
        if (!row) return null;
        const res = db
            .prepare(
                `
      UPDATE jobs SET state='processing', attempts=attempts+1, updated_at=?
      WHERE id=? AND (state='pending' OR state='failed')
    `
            )
            .run(nowISO(), row.id);
        if (res.changes === 1)
            return db.prepare("SELECT * FROM jobs WHERE id = ?").get(row.id);
        return null;
    });
    return txn();
}

// -----------------------------
// Job Execution with Timeout & Logging
// -----------------------------
function runJob(job) {
    return new Promise((resolve) => {
        console.log(`[worker] Running job ${job.id}: ${job.command}`);
        const timeoutSec = parseInt(configGet("timeout_sec") || "10", 10);

        const child = exec(
            job.command, { timeout: timeoutSec * 1000 },
            (error, stdout, stderr) => {
                const logFile = path.join(LOG_DIR, `job-${job.id}.log`);
                const logData = `
--- JOB ${job.id} ---
COMMAND: ${job.command}
TIME: ${nowISO()}

--- STDOUT ---
${stdout}
--- STDERR ---
${stderr}
--- ERROR ---
${error ? error.message : "none"}
-----------------------
`;
                fs.writeFileSync(logFile, logData);

                const attempts = job.attempts + 1;
                const now = nowISO();

                if (error) {
                    if (attempts > job.max_retries) {
                        moveToDead(job.id, error.message);
                        console.log(`[job ${job.id}] Permanently failed (DLQ)`);
                    } else {
                        const base = parseFloat(configGet("backoff_base") || "2");
                        const delay = Math.pow(base, attempts);
                        const available_at = Math.floor(Date.now() / 1000) + delay;
                        db.prepare(
                            `
            UPDATE jobs SET state='failed', updated_at=?, last_error=?, available_at=?
            WHERE id=?
          `
                        ).run(now, error.message, available_at, job.id);
                        console.log(`[job ${job.id}] Failed - retrying in ${delay}s`);
                    }
                } else {
                    db.prepare("UPDATE jobs SET state=?, updated_at=? WHERE id=?").run(
                        "completed",
                        now,
                        job.id
                    );
                    console.log(`[job ${job.id}] Completed successfully`);
                }
                resolve();
            }
        );
    });
}

// -----------------------------
// Worker Pool
// -----------------------------
class WorkerPool {
    constructor(count = 1) {
        this.count = count;
        this.running = false;
    }
    start() {
        if (this.running) return;
        this.running = true;
        for (let i = 0; i < this.count; i++) this.workerLoop(i);
    }
    stop() {
        this.running = false;
    }
    async workerLoop(idx) {
        while (this.running) {
            const job = claimJob();
            if (job) await runJob(job);
            else await sleep(300);
        }
    }
}

function startWorkers(count) {
    const pool = new WorkerPool(count);
    pool.start();
    console.log(`Started ${count} worker(s)...`);
    process.once("SIGINT", async() => {
        console.log("Gracefully stopping workers...");
        pool.stop();
        await sleep(1000);
        process.exit(0);
    });
}

// -----------------------------
// CLI Commands
// -----------------------------
const program = new Command();
program.name("queuectl").description("QueueCTL - Background Job Queue CLI");

program
    .command("enqueue")
    .argument("<jobJson>", "Job JSON string")
    .description("Add a new job to the queue")
    .action((jobJson) => {
        try {
            console.log("Enqueued:", enqueueJob(jobJson));
        } catch (e) {
            console.error("Error:", e.message);
        }
    });

program
    .command("worker")
    .option("--start", "Start workers")
    .option("--count <n>", "Number of workers", (v) => parseInt(v, 10), 1)
    .action((opts) => {
        if (opts.start) startWorkers(opts.count);
        else console.log("Use: queuectl worker --start --count N");
    });

program
    .command("status")
    .description("Show job counts")
    .action(() => console.log(getStatus()));
program
    .command("list")
    .option("--state <s>")
    .description("List jobs")
    .action((o) =>
        listJobs(o.state).forEach((j) => console.log(JSON.stringify(j)))
    );
program
    .command("dlq:list")
    .description("List DLQ jobs")
    .action(() =>
        listJobs("dead").forEach((j) => console.log(JSON.stringify(j)))
    );
program
    .command("dlq:retry")
    .argument("<id>")
    .description("Retry DLQ job")
    .action((id) => {
        db.prepare(
            "UPDATE jobs SET state='pending', attempts=0, available_at=0 WHERE id=? AND state='dead'"
        ).run(id);
        console.log("Retried job:", id);
    });
program
    .command("config")
    .argument("<action>")
    .argument("<key>")
    .argument("[value]")
    .description("Manage configuration")
    .action((a, k, v) => {
        if (a === "set") {
            configSet(k, v);
            console.log(`Set ${k}=${v}`);
        } else if (a === "get") console.log(`${k}=${configGet(k)}`);
        else console.log("Use: config get|set <key> [value]");
    });

program.parse(process.argv);
if (process.argv.length <= 2) program.help();