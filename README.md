# QueueCTL

A production-ready CLI-driven background job queue system with persistence, parallel workers, exponential backoff retries, and Dead Letter Queue.

## Features

- **Job Persistence**: SQLite database with WAL mode for concurrent access
- **Parallel Processing**: Workers with configurable concurrency
- **Exponential Backoff**: Automatic retry with exponential backoff for failed jobs
- **Dead Letter Queue**: Failed jobs after max retries move to DLQ for manual inspection
- **Priority Queue**: Jobs can have priority levels (higher = processed first)
- **Delayed Jobs**: Schedule jobs to run at a specific time
- **Graceful Shutdown**: Workers complete active jobs before stopping
- **No Duplicate Execution**: Jobs are marked as processing to prevent duplicate execution
- **Configuration System**: Runtime configuration for workers and retry behavior
- **Worker Heartbeat**: Track active workers and their health status

## Installation

```bash
npm install
```

## Project Structure

```
queuectl/
├── bin/
│   └── queuectl.js          # CLI entry point
├── lib/
│   ├── database.js          # SQLite database setup and schema
│   ├── job-queue.js         # Core queue management logic
│   └── worker.js            # Worker implementation
├── src/
│   └── index.js             # Public API exports
├── test/
│   └── integration-test.js  # Comprehensive integration test
├── data/
│   └── queuectl.db          # SQLite database (created automatically)
└── package.json
```

## Quick Start

### 1. Enqueue a Job

```bash
node bin/queuectl.js enqueue send-email --payload '{"to":"user@example.com","subject":"Hello"}'
```

### 2. Start a Worker

```bash
node bin/queuectl.js worker start --concurrency 5
```

The worker will process jobs continuously. Press Ctrl+C for graceful shutdown.

### 3. Check Status

```bash
node bin/queuectl.js status
```

## CLI Commands

### `enqueue` - Add Jobs to Queue

```bash
node bin/queuectl.js enqueue <name> [options]

Options:
  -p, --payload <json>        Job payload as JSON string (default: "{}")
  --priority <number>         Job priority, higher = more priority (default: 0)
  --max-retries <number>      Maximum retry attempts (default: from config)
  --delay <seconds>           Delay job execution by N seconds (default: 0)
```

**Examples:**

```bash
# Simple job
node bin/queuectl.js enqueue process-video

# Job with payload
node bin/queuectl.js enqueue send-email --payload '{"to":"user@example.com"}'

# High priority job
node bin/queuectl.js enqueue urgent-task --priority 10

# Delayed job (run in 60 seconds)
node bin/queuectl.js enqueue scheduled-task --delay 60

# Job with custom retry limit
node bin/queuectl.js enqueue risky-job --max-retries 5
```

### `worker` - Worker Management

```bash
node bin/queuectl.js worker <action> [options]

Actions:
  start    Start a new worker
  stop     Stop a worker by ID
  list     List all workers

Options:
  -c, --concurrency <number>  Number of concurrent jobs (default: from config)
  -i, --id <id>               Worker ID for stop action
```

**Examples:**

```bash
# Start worker with default concurrency
node bin/queuectl.js worker start

# Start worker with custom concurrency
node bin/queuectl.js worker start --concurrency 10

# Start worker with custom ID
node bin/queuectl.js worker start --id my-worker-1

# List all workers
node bin/queuectl.js worker list

# Stop a specific worker
node bin/queuectl.js worker stop --id worker-abc123
```

### `list` - List Jobs

```bash
node bin/queuectl.js list [options]

Options:
  -s, --status <status>  Filter by status: pending, processing, completed, failed
  -n, --name <name>      Filter by job name
  -l, --limit <number>   Limit results (default: 50)
```

**Examples:**

```bash
# List all jobs
node bin/queuectl.js list

# List pending jobs
node bin/queuectl.js list --status pending

# List failed jobs
node bin/queuectl.js list --status failed

# List jobs by name
node bin/queuectl.js list --name send-email

# List last 10 jobs
node bin/queuectl.js list --limit 10
```

### `status` - Queue Statistics

```bash
node bin/queuectl.js status
```

Shows:
- Total jobs, pending, processing, completed, failed counts
- Active workers and their statistics

### `dlq` - Dead Letter Queue Management

```bash
node bin/queuectl.js dlq <action> [options]

Actions:
  list     List jobs in Dead Letter Queue
  retry    Retry a job from DLQ

Options:
  -i, --id <id>           DLQ job ID for retry action
  -l, --limit <number>    Limit results for list (default: 50)
```

**Examples:**

```bash
# List DLQ jobs
node bin/queuectl.js dlq list

# Retry a specific DLQ job
node bin/queuectl.js dlq retry --id abc-123-def-456
```

### `config` - Configuration Management

```bash
node bin/queuectl.js config <action> [options]

Actions:
  get      Get a configuration value
  set      Set a configuration value
  list     List all configuration

Options:
  -k, --key <key>              Configuration key
  -v, --value <value>          Configuration value
  -d, --description <desc>     Configuration description
```

**Examples:**

```bash
# List all configuration
node bin/queuectl.js config list

# Get a specific config value
node bin/queuectl.js config get --key worker_concurrency

# Set a config value
node bin/queuectl.js config set --key worker_concurrency --value 10

# Set with description
node bin/queuectl.js config set --key my_setting --value 100 --description "Custom setting"
```

## Configuration Options

Default configuration values:

- `default_max_retries`: `3` - Default maximum retries for jobs
- `worker_concurrency`: `5` - Default concurrent jobs per worker
- `retry_backoff_base`: `2` - Base for exponential backoff (seconds)
- `worker_heartbeat_interval`: `30` - Worker heartbeat interval (seconds)
- `job_timeout`: `300` - Job timeout in seconds (0 = no timeout)

## How It Works

### Job Lifecycle

1. **Enqueued** → Job added with status `pending`
2. **Processing** → Worker picks up job, status changes to `processing`
3. **Completed** → Job succeeds, status changes to `completed`
4. **Failed & Retry** → Job fails, retry_count increments, exponential backoff applied, status back to `pending`
5. **Dead Letter Queue** → After max retries exhausted, job moved to DLQ with status `failed`

### Retry Logic with Exponential Backoff

When a job fails:
- If `retry_count < max_retries`: Job rescheduled with exponential backoff
- Backoff formula: `retry_backoff_base ^ (retry_count + 1)` seconds
- Example with base=2: 2s, 4s, 8s, 16s...

### Worker Behavior

- Workers poll for jobs every 1 second
- Process up to `concurrency` jobs in parallel
- Send heartbeat every 30 seconds (configurable)
- On shutdown (SIGINT/SIGTERM):
  - Stop accepting new jobs
  - Wait for active jobs to complete (max 30s)
  - Reset any incomplete jobs to pending
  - Exit gracefully

### No Duplicate Execution

Jobs are atomically updated to `processing` status when picked by a worker. This prevents multiple workers from processing the same job.

## Programmatic API

You can also use queuectl as a library:

```javascript
import { JobQueue, Worker } from 'queuectl';

// Enqueue a job
const jobQueue = new JobQueue();
const job = jobQueue.enqueue('my-job', { data: 'value' });

// Start a worker with custom processor
const worker = new Worker({
  concurrency: 5,
  processor: async (job) => {
    // Your job processing logic
    console.log('Processing:', job.name, job.payload);

    // Simulate work
    await someAsyncOperation(job.payload);

    // Return result (optional)
    return { success: true };
  }
});

await worker.start();
```

## Testing

Run the comprehensive integration test:

```bash
npm test
```

The test demonstrates:
1. Enqueuing multiple jobs with different configurations
2. Starting a worker with parallel processing
3. Successful job execution
4. Failed jobs with retry logic
5. Jobs moving to Dead Letter Queue
6. Retrying jobs from DLQ
7. Configuration management
8. Graceful worker shutdown

## Use Cases

- **Email sending**: Queue email jobs, retry on SMTP failures
- **Image processing**: Process uploaded images in background
- **Data imports**: Import large datasets without blocking
- **Webhook processing**: Handle incoming webhooks reliably
- **Report generation**: Generate heavy reports asynchronously
- **Scheduled tasks**: Run tasks at specific times
- **API integrations**: Call external APIs with retry logic

## Database Schema

### `jobs` Table
- Stores all jobs with status, payload, retry info
- Indexed on `status` and `scheduled_at` for efficient polling
- JSON payload for flexible job data

### `dead_letter_queue` Table
- Stores jobs that exhausted all retries
- Can be manually inspected and retried

### `workers` Table
- Tracks active workers
- Heartbeat mechanism to detect stale workers

### `config` Table
- Runtime configuration key-value store
- Can be updated without restarting workers

## Production Considerations

1. **Database Location**: By default stores in `data/queuectl.db`. For production, consider network-attached storage or backup strategy.

2. **Multiple Workers**: Run multiple worker processes for high throughput:
   ```bash
   # Terminal 1
   node bin/queuectl.js worker start --id worker-1

   # Terminal 2
   node bin/queuectl.js worker start --id worker-2
   ```

3. **Process Management**: Use a process manager like PM2:
   ```bash
   pm2 start bin/queuectl.js --name queuectl-worker -- worker start
   ```

4. **Monitoring**: Monitor DLQ regularly and investigate failed jobs

5. **Cleanup**: Periodically clean up old completed jobs:
   ```javascript
   // Delete completed jobs older than 7 days
   db.prepare('DELETE FROM jobs WHERE status = "completed" AND completed_at < ?')
     .run(Math.floor(Date.now() / 1000) - 7 * 24 * 60 * 60);
   ```

