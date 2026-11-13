import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    include: ['test/**/*.test.ts'],
    // Starts Kafka, the Schema Registry and the Collector once for the run, and stops them at the end.
    globalSetup: ['test/global-setup.ts'],
    // The test files share the broker's topic and the Collector, so run them one after another.
    fileParallelism: false,
    testTimeout: 30_000,
    hookTimeout: 120_000,
  },
});
