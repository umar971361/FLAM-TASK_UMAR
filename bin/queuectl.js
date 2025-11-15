#!/usr/bin/env node

import { Command } from 'commander';
import jobQueue from '../lib/job-queue.js';
import { Worker } from '../lib/worker.js';

const program = new Command();

program
  .name('queuectl')
  .description('CLI-driven background job queue system')
  .version('1.0.0');

program
  .command('enqueue')
  .description('Enqueue a new job')
  .argument('<name>', 'Job name/type')
  .option('-p, --payload <json>', 'Job payload as JSON string', '{}')
  .option('--priority <number>', 'Job priority (higher = more priority)', '0')
  .option('--max-retries <number>', 'Maximum retry attempts')
  .option('--delay <seconds>', 'Delay job execution by N seconds', '0')
  .action((name, options) => {
    try {
      let payload = {};
      try {
        payload = JSON.parse(options.payload);
      } catch (e) {
        console.error('Invalid JSON payload:', e.message);
        process.exit(1);
      }

      const jobOptions = {
        priority: parseInt(options.priority)
      };

      if (options.maxRetries !== undefined) {
        jobOptions.maxRetries = parseInt(options.maxRetries);
      }

      if (options.delay) {
        const delaySeconds = parseInt(options.delay);
        jobOptions.scheduledAt = Math.floor(Date.now() / 1000) + delaySeconds;
      }

      const job = jobQueue.enqueue(name, payload, jobOptions);

      console.log('Job enqueued successfully:');
      console.log(`  ID: ${job.id}`);
      console.log(`  Name: ${job.name}`);
      console.log(`  Priority: ${job.priority}`);
      console.log(`  Max Retries: ${job.maxRetries}`);
    } catch (error) {
      console.error('Error enqueuing job:', error.message);
      process.exit(1);
    }
  });

program
  .command('worker')
  .description('Worker management commands')
  .argument('<action>', 'Action: start, stop, list')
  .option('-c, --concurrency <number>', 'Number of concurrent jobs')
  .option('-i, --id <id>', 'Worker ID for stop action')
  .action(async (action, options) => {
    try {
      if (action === 'start') {
        const workerOptions = {};

        if (options.concurrency) {
          workerOptions.concurrency = parseInt(options.concurrency);
        }

        if (options.id) {
          workerOptions.id = options.id;
        }

        const worker = new Worker(workerOptions);
        await worker.start();

        await new Promise(() => {});
      } else if (action === 'stop') {
        if (!options.id) {
          console.error('Worker ID required for stop action. Use --id <worker-id>');
          process.exit(1);
        }

        const success = Worker.stopWorker(options.id);

        if (success) {
          console.log(`Worker ${options.id} stopped`);
        } else {
          console.log(`Worker ${options.id} not found`);
          process.exit(1);
        }
      } else if (action === 'list') {
        const workers = Worker.listWorkers();

        if (workers.length === 0) {
          console.log('No workers found');
          return;
        }

        console.log('\nWorkers:');
        console.log('─'.repeat(100));

        workers.forEach(worker => {
          const lastHeartbeat = new Date(worker.last_heartbeat * 1000).toLocaleString();
          const started = new Date(worker.started_at * 1000).toLocaleString();

          console.log(`ID: ${worker.id}`);
          console.log(`  Status: ${worker.status}`);
          console.log(`  Concurrency: ${worker.concurrency}`);
          console.log(`  Jobs Processed: ${worker.jobs_processed}`);
          console.log(`  Started: ${started}`);
          console.log(`  Last Heartbeat: ${lastHeartbeat}`);
          console.log('─'.repeat(100));
        });
      } else {
        console.error(`Unknown action: ${action}`);
        console.error('Valid actions: start, stop, list');
        process.exit(1);
      }
    } catch (error) {
      console.error('Error:', error.message);
      process.exit(1);
    }
  });

program
  .command('list')
  .description('List jobs in the queue')
  .option('-s, --status <status>', 'Filter by status (pending, processing, completed, failed)')
  .option('-n, --name <name>', 'Filter by job name')
  .option('-l, --limit <number>', 'Limit number of results', '50')
  .action((options) => {
    try {
      const filters = {
        limit: parseInt(options.limit)
      };

      if (options.status) {
        filters.status = options.status;
      }

      if (options.name) {
        filters.name = options.name;
      }

      const jobs = jobQueue.listJobs(filters);

      if (jobs.length === 0) {
        console.log('No jobs found');
        return;
      }

      console.log(`\nFound ${jobs.length} job(s):`);
      console.log('─'.repeat(100));

      jobs.forEach(job => {
        const created = new Date(job.created_at * 1000).toLocaleString();
        const scheduled = new Date(job.scheduled_at * 1000).toLocaleString();

        console.log(`ID: ${job.id}`);
        console.log(`  Name: ${job.name}`);
        console.log(`  Status: ${job.status}`);
        console.log(`  Priority: ${job.priority}`);
        console.log(`  Retry: ${job.retry_count}/${job.max_retries}`);
        console.log(`  Created: ${created}`);
        console.log(`  Scheduled: ${scheduled}`);

        if (job.worker_id) {
          console.log(`  Worker: ${job.worker_id}`);
        }

        if (job.error) {
          console.log(`  Error: ${job.error}`);
        }

        console.log('─'.repeat(100));
      });
    } catch (error) {
      console.error('Error listing jobs:', error.message);
      process.exit(1);
    }
  });

program
  .command('status')
  .description('Show queue status and statistics')
  .action(() => {
    try {
      const stats = jobQueue.getQueueStats();

      console.log('\nQueue Status:');
      console.log('─'.repeat(50));
      console.log(`Total Jobs:      ${stats.total}`);
      console.log(`Pending:         ${stats.pending}`);
      console.log(`Processing:      ${stats.processing}`);
      console.log(`Completed:       ${stats.completed}`);
      console.log(`Failed:          ${stats.failed}`);
      console.log('─'.repeat(50));

      const workers = Worker.listWorkers();
      const activeWorkers = workers.filter(w => w.status === 'active');

      console.log(`\nActive Workers:  ${activeWorkers.length}`);

      if (activeWorkers.length > 0) {
        activeWorkers.forEach(worker => {
          console.log(`  ${worker.id}: ${worker.jobs_processed} jobs processed`);
        });
      }

      console.log('');
    } catch (error) {
      console.error('Error getting status:', error.message);
      process.exit(1);
    }
  });

program
  .command('dlq')
  .description('Dead Letter Queue management')
  .argument('<action>', 'Action: list, retry')
  .option('-i, --id <id>', 'DLQ job ID for retry action')
  .option('-l, --limit <number>', 'Limit number of results for list', '50')
  .action((action, options) => {
    try {
      if (action === 'list') {
        const limit = parseInt(options.limit);
        const dlqJobs = jobQueue.listDeadLetterQueue(limit);

        if (dlqJobs.length === 0) {
          console.log('Dead Letter Queue is empty');
          return;
        }

        console.log(`\nDead Letter Queue (${dlqJobs.length} job(s)):`);
        console.log('─'.repeat(100));

        dlqJobs.forEach(job => {
          const failed = new Date(job.failed_at * 1000).toLocaleString();

          console.log(`DLQ ID: ${job.id}`);
          console.log(`  Original Job ID: ${job.job_id}`);
          console.log(`  Name: ${job.name}`);
          console.log(`  Failed At: ${failed}`);
          console.log(`  Retry Count: ${job.retry_count}`);

          if (job.error) {
            console.log(`  Error: ${job.error}`);
          }

          console.log('─'.repeat(100));
        });
      } else if (action === 'retry') {
        if (!options.id) {
          console.error('DLQ job ID required for retry action. Use --id <dlq-id>');
          process.exit(1);
        }

        const result = jobQueue.retryFromDeadLetterQueue(options.id);

        console.log('Job moved from DLQ back to queue:');
        console.log(`  New Job ID: ${result.id}`);
        console.log(`  Name: ${result.name}`);
      } else {
        console.error(`Unknown action: ${action}`);
        console.error('Valid actions: list, retry');
        process.exit(1);
      }
    } catch (error) {
      console.error('Error:', error.message);
      process.exit(1);
    }
  });

program
  .command('config')
  .description('Configuration management')
  .argument('<action>', 'Action: get, set, list')
  .option('-k, --key <key>', 'Configuration key')
  .option('-v, --value <value>', 'Configuration value')
  .option('-d, --description <desc>', 'Configuration description')
  .action((action, options) => {
    try {
      if (action === 'get') {
        if (!options.key) {
          console.error('Config key required. Use --key <key>');
          process.exit(1);
        }

        const value = jobQueue.getConfig(options.key);

        if (value === null) {
          console.log(`Config key '${options.key}' not found`);
          process.exit(1);
        }

        console.log(`${options.key}: ${value}`);
      } else if (action === 'set') {
        if (!options.key || !options.value) {
          console.error('Config key and value required. Use --key <key> --value <value>');
          process.exit(1);
        }

        jobQueue.setConfig(options.key, options.value, options.description || '');

        console.log(`Config updated: ${options.key} = ${options.value}`);
      } else if (action === 'list') {
        const configs = jobQueue.getAllConfig();

        console.log('\nConfiguration:');
        console.log('─'.repeat(80));

        configs.forEach(config => {
          console.log(`${config.key}: ${config.value}`);

          if (config.description) {
            console.log(`  ${config.description}`);
          }

          console.log('');
        });
      } else {
        console.error(`Unknown action: ${action}`);
        console.error('Valid actions: get, set, list');
        process.exit(1);
      }
    } catch (error) {
      console.error('Error:', error.message);
      process.exit(1);
    }
  });

program.parse();
