import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    include: ['test/**/*.test.ts'],
    // Starts Kafka and the Schema Registry once for the run, and stops them at the end.
    globalSetup: ['test/global-setup.ts'],
    // The test files share the broker, so run them one after another.
    fileParallelism: false,
    testTimeout: 30_000,
    hookTimeout: 120_000,
  },
});
