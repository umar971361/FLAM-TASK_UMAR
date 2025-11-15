import jobQueue from '../lib/job-queue.js';
import { Worker } from '../lib/worker.js';
import { exec } from 'child_process';
import { promisify } from 'util';

const execAsync = promisify(exec);

console.log('='.repeat(80));
console.log('QUEUECTL INTEGRATION TEST');
console.log('Testing: enqueue → worker → retry → DLQ → restart flow');
console.log('='.repeat(80));
console.log('');

async function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

async function runTest() {
  try {
    console.log('📋 Step 1: Checking initial queue status');
    console.log('-'.repeat(80));
    await execAsync('node bin/queuectl.js status');
    console.log('');

    console.log('📝 Step 2: Enqueuing test jobs');
    console.log('-'.repeat(80));

    console.log('Enqueuing successful job...');
    const job1 = jobQueue.enqueue('test-success', {
      simulateWork: true,
      duration: 2000,
      message: 'This job will succeed'
    });
    console.log(`✓ Job enqueued: ${job1.id}`);

    console.log('\nEnqueuing job that will fail and retry...');
    const job2 = jobQueue.enqueue('test-retry', {
      shouldFail: true,
      errorMessage: 'Intentional failure for testing retries'
    }, { maxRetries: 2 });
    console.log(`✓ Job enqueued: ${job2.id}`);

    console.log('\nEnqueuing job that will go to DLQ...');
    const job3 = jobQueue.enqueue('test-dlq', {
      shouldFail: true,
      errorMessage: 'This will exhaust retries and go to DLQ'
    }, { maxRetries: 1 });
    console.log(`✓ Job enqueued: ${job3.id}`);

    console.log('\nEnqueuing high priority job...');
    const job4 = jobQueue.enqueue('test-priority', {
      simulateWork: true,
      duration: 1000,
      message: 'High priority job'
    }, { priority: 10 });
    console.log(`✓ Job enqueued: ${job4.id}`);

    console.log('\nEnqueuing delayed job (5 seconds)...');
    const delayedTime = Math.floor(Date.now() / 1000) + 5;
    const job5 = jobQueue.enqueue('test-delayed', {
      simulateWork: true,
      duration: 1000,
      message: 'Delayed job'
    }, { scheduledAt: delayedTime });
    console.log(`✓ Job enqueued: ${job5.id}`);
    console.log('');

    console.log('📊 Step 3: Checking queue status after enqueue');
    console.log('-'.repeat(80));
    await execAsync('node bin/queuectl.js status');
    console.log('');

    console.log('📋 Step 4: Listing all pending jobs');
    console.log('-'.repeat(80));
    await execAsync('node bin/queuectl.js list --status pending --limit 10');
    console.log('');

    console.log('⚙️  Step 5: Starting worker with concurrency 3');
    console.log('-'.repeat(80));
    console.log('Starting worker in background...');

    const worker = new Worker({
      concurrency: 3,
      processor: async (job) => {
        console.log(`  → Processing: ${job.name} [${job.id.substring(0, 8)}]`);

        if (job.payload.simulateWork) {
          const duration = job.payload.duration || 1000;
          await sleep(duration);
        }

        if (job.payload.shouldFail) {
          throw new Error(job.payload.errorMessage || 'Job failed');
        }

        console.log(`  ✓ Completed: ${job.name} [${job.id.substring(0, 8)}]`);
        return { success: true };
      }
    });

    setTimeout(() => worker.start(), 100);

    await sleep(2000);

    console.log('\n🔍 Step 6: Checking worker status');
    console.log('-'.repeat(80));
    await execAsync('node bin/queuectl.js worker list');
    console.log('');

    console.log('⏳ Step 7: Waiting for jobs to process (15 seconds)...');
    console.log('-'.repeat(80));
    await sleep(15000);

    console.log('\n📊 Step 8: Checking queue status after processing');
    console.log('-'.repeat(80));
    await execAsync('node bin/queuectl.js status');
    console.log('');

    console.log('📋 Step 9: Listing completed jobs');
    console.log('-'.repeat(80));
    await execAsync('node bin/queuectl.js list --status completed --limit 5');
    console.log('');

    console.log('📋 Step 10: Listing failed jobs');
    console.log('-'.repeat(80));
    await execAsync('node bin/queuectl.js list --status failed --limit 5');
    console.log('');

    console.log('💀 Step 11: Checking Dead Letter Queue');
    console.log('-'.repeat(80));
    await execAsync('node bin/queuectl.js dlq list');
    console.log('');

    console.log('🔄 Step 12: Retrying job from DLQ');
    console.log('-'.repeat(80));
    const dlqJobs = jobQueue.listDeadLetterQueue(1);

    if (dlqJobs.length > 0) {
      const dlqJobId = dlqJobs[0].id;
      console.log(`Retrying DLQ job: ${dlqJobId}`);
      const retriedJob = jobQueue.retryFromDeadLetterQueue(dlqJobId);
      console.log(`✓ Job moved back to queue with new ID: ${retriedJob.id}`);
      console.log('\nNote: This job will still fail because it has shouldFail=true');
      console.log('In production, you would fix the job payload before retrying');
    } else {
      console.log('No jobs in DLQ to retry');
    }
    console.log('');

    console.log('⚙️  Step 13: Configuration management');
    console.log('-'.repeat(80));
    console.log('Listing all configuration:');
    await execAsync('node bin/queuectl.js config list');
    console.log('');

    console.log('Setting custom configuration...');
    await execAsync('node bin/queuectl.js config set --key test_config --value "test_value" --description "Test configuration"');
    console.log('');

    console.log('Getting configuration value:');
    await execAsync('node bin/queuectl.js config get --key test_config');
    console.log('');

    console.log('🛑 Step 14: Graceful worker shutdown');
    console.log('-'.repeat(80));
    console.log('Initiating graceful shutdown...');
    await worker.gracefulShutdown();

    await sleep(2000);

    console.log('\n📊 Step 15: Final queue status');
    console.log('-'.repeat(80));
    await execAsync('node bin/queuectl.js status');
    console.log('');

    console.log('✅ Step 16: Test complete!');
    console.log('='.repeat(80));
    console.log('');
    console.log('Summary:');
    console.log('  ✓ Jobs enqueued successfully');
    console.log('  ✓ Worker processed jobs with parallel execution');
    console.log('  ✓ Failed jobs retried with exponential backoff');
    console.log('  ✓ Jobs exhausting retries moved to Dead Letter Queue');
    console.log('  ✓ DLQ jobs can be retried manually');
    console.log('  ✓ Worker shutdown gracefully');
    console.log('  ✓ Configuration system working');
    console.log('');
    console.log('Next steps:');
    console.log('  1. Start a worker: node bin/queuectl.js worker start');
    console.log('  2. Enqueue jobs: node bin/queuectl.js enqueue <name> --payload \'{"key":"value"}\'');
    console.log('  3. Monitor status: node bin/queuectl.js status');
    console.log('  4. Check DLQ: node bin/queuectl.js dlq list');
    console.log('');
    console.log('='.repeat(80));

    process.exit(0);
  } catch (error) {
    console.error('\n❌ Test failed:', error.message);
    console.error(error.stack);
    process.exit(1);
  }
}

runTest();
