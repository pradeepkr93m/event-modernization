import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    include: ['after/test/**/*.test.ts'],
    testTimeout: 60_000,
    hookTimeout: 60_000,
    fileParallelism: false,
    env: { OTEL_SDK_DISABLED: 'true', KAFKAJS_NO_PARTITIONER_WARNING: '1', LOG_LEVEL: 'error' },
  },
});
