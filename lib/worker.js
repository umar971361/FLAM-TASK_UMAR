import db from './database.js';
import jobQueue from './job-queue.js';
import { randomUUID } from 'crypto';

export class Worker {
  constructor(options = {}) {
    this.id = options.id || `worker-${randomUUID().substring(0, 8)}`;
    this.concurrency = options.concurrency || parseInt(jobQueue.getConfig('worker_concurrency'));
    this.running = false;
    this.stopping = false;
    this.activeJobs = new Map();
    this.jobProcessor = options.processor || this.defaultProcessor;
    this.heartbeatInterval = null;
    this.pollInterval = null;
  }

  async start() {
    if (this.running) {
      throw new Error('Worker already running');
    }

    this.running = true;
    this.stopping = false;

    this.registerWorker();
    console.log(`Worker ${this.id} started with concurrency ${this.concurrency}`);

    this.startHeartbeat();
    this.startPolling();

    process.on('SIGINT', () => this.gracefulShutdown());
    process.on('SIGTERM', () => this.gracefulShutdown());
  }

  registerWorker() {
    const now = Math.floor(Date.now() / 1000);

    const stmt = db.prepare(`
      INSERT INTO workers (id, status, concurrency, started_at, last_heartbeat)
      VALUES (?, 'active', ?, ?, ?)
      ON CONFLICT(id) DO UPDATE SET
        status = 'active',
        concurrency = excluded.concurrency,
        started_at = excluded.started_at,
        last_heartbeat = excluded.last_heartbeat,
        updated_at = excluded.last_heartbeat
    `);

    stmt.run(this.id, this.concurrency, now, now);
  }

  startHeartbeat() {
    const intervalSeconds = parseInt(jobQueue.getConfig('worker_heartbeat_interval'));

    this.heartbeatInterval = setInterval(() => {
      if (!this.running) return;

      const now = Math.floor(Date.now() / 1000);
      const stmt = db.prepare(`
        UPDATE workers
        SET last_heartbeat = ?,
            jobs_processed = ?,
            updated_at = ?
        WHERE id = ?
      `);

      const jobsProcessed = this.getJobsProcessedCount();
      stmt.run(now, jobsProcessed, now, this.id);
    }, intervalSeconds * 1000);
  }

  startPolling() {
    this.pollInterval = setInterval(() => {
      if (!this.running || this.stopping) return;

      const availableSlots = this.concurrency - this.activeJobs.size;

      for (let i = 0; i < availableSlots; i++) {
        this.processNextJob();
      }
    }, 1000);
  }

  async processNextJob() {
    if (this.activeJobs.size >= this.concurrency || this.stopping) {
      return;
    }

    const job = jobQueue.getNextJob(this.id);

    if (!job) {
      return;
    }

    this.activeJobs.set(job.id, job);

    try {
      console.log(`Processing job ${job.id} (${job.name})`);

      const timeout = parseInt(jobQueue.getConfig('job_timeout')) * 1000;
      const processor = this.jobProcessor(job);

      let result;
      if (timeout > 0) {
        result = await this.withTimeout(processor, timeout);
      } else {
        result = await processor;
      }

      jobQueue.completeJob(job.id);
      console.log(`Job ${job.id} completed successfully`);

      this.activeJobs.delete(job.id);
      this.incrementJobsProcessed();
    } catch (error) {
      console.error(`Job ${job.id} failed: ${error.message}`);

      jobQueue.failJob(job.id, error.message);
      this.activeJobs.delete(job.id);
    }
  }

  async defaultProcessor(job) {
    console.log(`Executing job: ${job.name}`, job.payload);

    if (job.payload.simulateWork) {
      const duration = job.payload.duration || 1000;
      await new Promise(resolve => setTimeout(resolve, duration));
    }

    if (job.payload.shouldFail) {
      throw new Error(job.payload.errorMessage || 'Job failed intentionally');
    }

    return { success: true };
  }

  async withTimeout(promise, ms) {
    return Promise.race([
      promise,
      new Promise((_, reject) =>
        setTimeout(() => reject(new Error(`Job timed out after ${ms}ms`)), ms)
      )
    ]);
  }

  async gracefulShutdown() {
    if (this.stopping) return;

    console.log(`\nWorker ${this.id} shutting down gracefully...`);
    this.stopping = true;

    const stmt = db.prepare(`
      UPDATE workers
      SET status = 'stopping',
          updated_at = ?
      WHERE id = ?
    `);

    stmt.run(Math.floor(Date.now() / 1000), this.id);

    if (this.pollInterval) {
      clearInterval(this.pollInterval);
    }

    console.log(`Waiting for ${this.activeJobs.size} active jobs to complete...`);

    const maxWait = 30000;
    const startTime = Date.now();

    while (this.activeJobs.size > 0 && Date.now() - startTime < maxWait) {
      await new Promise(resolve => setTimeout(resolve, 500));
    }

    if (this.activeJobs.size > 0) {
      console.log(`Warning: ${this.activeJobs.size} jobs still active after timeout`);

      for (const [jobId] of this.activeJobs) {
        const resetStmt = db.prepare(`
          UPDATE jobs
          SET status = 'pending',
              worker_id = NULL,
              started_at = NULL,
              updated_at = ?
          WHERE id = ?
        `);

        resetStmt.run(Math.floor(Date.now() / 1000), jobId);
      }
    }

    if (this.heartbeatInterval) {
      clearInterval(this.heartbeatInterval);
    }

    this.running = false;

    const updateStmt = db.prepare(`
      UPDATE workers
      SET status = 'stopped',
          updated_at = ?
      WHERE id = ?
    `);

    updateStmt.run(Math.floor(Date.now() / 1000), this.id);

    console.log(`Worker ${this.id} stopped`);
    process.exit(0);
  }

  getJobsProcessedCount() {
    const stmt = db.prepare('SELECT jobs_processed FROM workers WHERE id = ?');
    const result = stmt.get(this.id);
    return result ? result.jobs_processed : 0;
  }

  incrementJobsProcessed() {
    const stmt = db.prepare(`
      UPDATE workers
      SET jobs_processed = jobs_processed + 1,
          updated_at = ?
      WHERE id = ?
    `);

    stmt.run(Math.floor(Date.now() / 1000), this.id);
  }

  static listWorkers() {
    const stmt = db.prepare('SELECT * FROM workers ORDER BY started_at DESC');
    return stmt.all();
  }

  static stopWorker(workerId) {
    const now = Math.floor(Date.now() / 1000);

    const stmt = db.prepare(`
      UPDATE workers
      SET status = 'stopped',
          updated_at = ?
      WHERE id = ?
    `);

    const result = stmt.run(now, workerId);

    return result.changes > 0;
  }
}

export default Worker;
