# queuectl# QueueCTL

QueueCTL is a CLI-based background job queue built with Node.js and SQLite.

## 🚀 Features
- Persistent job storage
- Multiple workers
- Automatic retries with exponential backoff
- Dead Letter Queue (DLQ)
- Timeout for long jobs
- Output logging to `logs/`

---

## 🧩 Setup

```bash
npm init -y
npm install commander better-sqlite3 uuid
chmod +x queuectl.js test_queuectl.sh
