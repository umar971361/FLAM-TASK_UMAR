import db from './database.js';
import { randomUUID } from 'crypto';

export class JobQueue {
  constructor() {
    this.db = db;
  }

  enqueue(name, payload = {}, options = {}) {
    const id = randomUUID();
    const priority = options.priority || 0;
    const maxRetries = options.maxRetries !== undefined ? options.maxRetries : this.getConfig('default_max_retries');
    const scheduledAt = options.scheduledAt || Math.floor(Date.now() / 1000);

    const stmt = this.db.prepare(`
      INSERT INTO jobs (id, name, payload, priority, max_retries, scheduled_at)
      VALUES (?, ?, ?, ?, ?, ?)
    `);

    stmt.run(id, name, JSON.stringify(payload), priority, maxRetries, scheduledAt);

    return { id, name, payload, priority, maxRetries, scheduledAt };
  }

  getNextJob(workerId) {
    const now = Math.floor(Date.now() / 1000);

    const stmt = this.db.prepare(`
      UPDATE jobs
      SET status = 'processing',
          worker_id = ?,
          started_at = ?,
          updated_at = ?
      WHERE id = (
        SELECT id FROM jobs
        WHERE status = 'pending'
          AND scheduled_at <= ?
        ORDER BY priority DESC, scheduled_at ASC
        LIMIT 1
      )
      RETURNING *
    `);

    const job = stmt.get(workerId, now, now, now);

    if (job) {
      job.payload = JSON.parse(job.payload || '{}');
    }

    return job;
  }

  completeJob(jobId) {
    const now = Math.floor(Date.now() / 1000);

    const stmt = this.db.prepare(`
      UPDATE jobs
      SET status = 'completed',
          completed_at = ?,
          updated_at = ?
      WHERE id = ?
    `);

    stmt.run(now, now, jobId);
  }

  failJob(jobId, error) {
    const now = Math.floor(Date.now() / 1000);
    const job = this.getJob(jobId);

    if (!job) return;

    if (job.retry_count >= job.max_retries) {
      this.moveToDeadLetterQueue(job, error);
    } else {
      const backoffBase = parseInt(this.getConfig('retry_backoff_base'));
      const backoffSeconds = Math.pow(backoffBase, job.retry_count + 1);
      const nextScheduledAt = now + backoffSeconds;

      const stmt = this.db.prepare(`
        UPDATE jobs
        SET status = 'pending',
            retry_count = retry_count + 1,
            error = ?,
            scheduled_at = ?,
            worker_id = NULL,
            started_at = NULL,
            updated_at = ?
        WHERE id = ?
      `);

      stmt.run(error, nextScheduledAt, now, jobId);
    }
  }

  moveToDeadLetterQueue(job, error) {
    const id = randomUUID();
    const now = Math.floor(Date.now() / 1000);

    const insertStmt = this.db.prepare(`
      INSERT INTO dead_letter_queue (id, job_id, name, payload, error, retry_count, failed_at)
      VALUES (?, ?, ?, ?, ?, ?, ?)
    `);

    insertStmt.run(
      id,
      job.id,
      job.name,
      JSON.stringify(job.payload),
      error,
      job.retry_count,
      now
    );

    const updateStmt = this.db.prepare(`
      UPDATE jobs
      SET status = 'failed',
          error = ?,
          completed_at = ?,
          updated_at = ?
      WHERE id = ?
    `);

    updateStmt.run(error, now, now, job.id);
  }

  getJob(jobId) {
    const stmt = this.db.prepare('SELECT * FROM jobs WHERE id = ?');
    const job = stmt.get(jobId);

    if (job) {
      job.payload = JSON.parse(job.payload || '{}');
    }

    return job;
  }

  listJobs(filters = {}) {
    let query = 'SELECT * FROM jobs WHERE 1=1';
    const params = [];

    if (filters.status) {
      query += ' AND status = ?';
      params.push(filters.status);
    }

    if (filters.name) {
      query += ' AND name = ?';
      params.push(filters.name);
    }

    if (filters.workerId) {
      query += ' AND worker_id = ?';
      params.push(filters.workerId);
    }

    query += ' ORDER BY created_at DESC';

    if (filters.limit) {
      query += ' LIMIT ?';
      params.push(filters.limit);
    }

    const stmt = this.db.prepare(query);
    const jobs = stmt.all(...params);

    return jobs.map(job => {
      job.payload = JSON.parse(job.payload || '{}');
      return job;
    });
  }

  getQueueStats() {
    const stmt = this.db.prepare(`
      SELECT
        status,
        COUNT(*) as count
      FROM jobs
      GROUP BY status
    `);

    const results = stmt.all();
    const stats = {
      pending: 0,
      processing: 0,
      completed: 0,
      failed: 0,
      total: 0
    };

    results.forEach(row => {
      stats[row.status] = row.count;
      stats.total += row.count;
    });

    return stats;
  }

  listDeadLetterQueue(limit = 50) {
    const stmt = this.db.prepare(`
      SELECT * FROM dead_letter_queue
      ORDER BY failed_at DESC
      LIMIT ?
    `);

    const jobs = stmt.all(limit);

    return jobs.map(job => {
      job.payload = JSON.parse(job.payload || '{}');
      return job;
    });
  }

  retryFromDeadLetterQueue(dlqId) {
    const dlqStmt = this.db.prepare('SELECT * FROM dead_letter_queue WHERE id = ?');
    const dlqJob = dlqStmt.get(dlqId);

    if (!dlqJob) {
      throw new Error(`DLQ job ${dlqId} not found`);
    }

    const maxRetries = parseInt(this.getConfig('default_max_retries'));
    const jobId = randomUUID();
    const now = Math.floor(Date.now() / 1000);

    const insertStmt = this.db.prepare(`
      INSERT INTO jobs (id, name, payload, max_retries, scheduled_at)
      VALUES (?, ?, ?, ?, ?)
    `);

    insertStmt.run(jobId, dlqJob.name, dlqJob.payload, maxRetries, now);

    const deleteStmt = this.db.prepare('DELETE FROM dead_letter_queue WHERE id = ?');
    deleteStmt.run(dlqId);

    return { id: jobId, name: dlqJob.name };
  }

  getConfig(key) {
    const stmt = this.db.prepare('SELECT value FROM config WHERE key = ?');
    const result = stmt.get(key);
    return result ? result.value : null;
  }

  setConfig(key, value, description = '') {
    const now = Math.floor(Date.now() / 1000);

    const stmt = this.db.prepare(`
      INSERT INTO config (key, value, description, updated_at)
      VALUES (?, ?, ?, ?)
      ON CONFLICT(key) DO UPDATE SET
        value = excluded.value,
        description = CASE
          WHEN excluded.description = '' THEN description
          ELSE excluded.description
        END,
        updated_at = excluded.updated_at
    `);

    stmt.run(key, value.toString(), description, now);
  }

  getAllConfig() {
    const stmt = this.db.prepare('SELECT * FROM config ORDER BY key');
    return stmt.all();
  }
}

export default new JobQueue();
