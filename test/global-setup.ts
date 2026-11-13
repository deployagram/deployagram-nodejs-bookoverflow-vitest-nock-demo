import { randomUUID } from 'node:crypto';
import type { TestProject } from 'vitest/node';
import { startDeployagramEnvironment, stopDeployagramEnvironment } from '@deployagram/environment';
import { DiagramLoggerClient } from '@deployagram/logger-client';
import type { StartedKafkaContainer } from '@testcontainers/kafka';
import type { StartedTestContainer } from 'testcontainers';
import { networkBootstrapServersOf, brokersOf, createTopic, startKafka, SUGGESTIONS_TOPIC, waitUntilBrokerReady } from './support/kafka.js';
import { networkSchemaRegistryUrlOf, schemaRegistryUrlOf, startSchemaRegistry } from './support/schema-registry.js';

declare module 'vitest' {
  export interface ProvidedContext {
    /** The Kafka broker, as the test process reaches it. */
    kafkaBrokers: string[];
    /** The Schema Registry, as the test process reaches it. */
    schemaRegistryUrl: string;
  }
}

/**
 * Starts Kafka, the Schema Registry and the Collector once for the whole run, before any test file. Each test file
 * then reads the broker and registry addresses it needs. The teardown stops what this run started.
 */
export default async function setup(project: TestProject): Promise<() => Promise<void>> {
  // Finds or starts the Collector. There is no Proxy: the Collector is in runtime mode, so the run can point it at
  // its broker and registry.
  const deployagram = await startDeployagramEnvironment({
    proxy: false,
    loggerEnvironment: { KAFKA_BROKER_LOCATION_MODE: 'RUNTIME', SCHEMA_REGISTRY_LOCATION_MODE: 'RUNTIME' },
  });

  // Unique names per run, so a run never reaches another run's containers.
  const suffix = randomUUID().slice(0, 8);
  const kafkaAlias = `bookoverflow-kafka-${suffix}`;
  const registryAlias = `bookoverflow-schema-registry-${suffix}`;

  let kafka: StartedKafkaContainer | undefined;
  let schemaRegistry: StartedTestContainer | undefined;
  try {
    kafka = await startKafka(kafkaAlias);
    const brokers = brokersOf(kafka);
    await waitUntilBrokerReady(brokers);
    await createTopic(brokers, SUGGESTIONS_TOPIC);

    schemaRegistry = await startSchemaRegistry(registryAlias, kafkaAlias);
    const schemaRegistryUrl = schemaRegistryUrlOf(schemaRegistry);

    // The Collector reads each produced record from the broker, and decodes it with the registry.
    const logger = new DiagramLoggerClient({ baseUrl: deployagram.logger.url });
    await logger.configureKafkaBroker(networkBootstrapServersOf(kafkaAlias));
    await logger.configureSchemaRegistry(networkSchemaRegistryUrlOf(registryAlias));

    project.provide('kafkaBrokers', brokers);
    project.provide('schemaRegistryUrl', schemaRegistryUrl);
  } catch (error) {
    await schemaRegistry?.stop();
    await kafka?.stop();
    await stopDeployagramEnvironment();
    throw error;
  }

  return async () => {
    await schemaRegistry?.stop();
    await kafka?.stop();
    await stopDeployagramEnvironment();
  };
}
