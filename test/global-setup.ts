import { randomUUID } from 'node:crypto';
import { Network, type StartedNetwork, type StartedTestContainer } from 'testcontainers';
import type { StartedKafkaContainer } from '@testcontainers/kafka';
import type { TestProject } from 'vitest/node';
import { brokersOf, createTopic, startKafka, SUGGESTIONS_TOPIC, waitUntilBrokerReady } from './support/kafka.js';
import { schemaRegistryUrlOf, startSchemaRegistry } from './support/schema-registry.js';

declare module 'vitest' {
  export interface ProvidedContext {
    /** The Kafka broker, as the test process reaches it. */
    kafkaBrokers: string[];
    /** The Schema Registry, as the test process reaches it. */
    schemaRegistryUrl: string;
  }
}

/**
 * Starts Kafka and the Schema Registry once for the whole run, before any test file. Each test file then reads the
 * broker and registry addresses it needs. The teardown stops what this run started.
 */
export default async function setup(project: TestProject): Promise<() => Promise<void>> {
  let network: StartedNetwork | undefined;
  let kafka: StartedKafkaContainer | undefined;
  let schemaRegistry: StartedTestContainer | undefined;
  const stop = async () => {
    await schemaRegistry?.stop();
    await kafka?.stop();
    await network?.stop();
  };

  try {
    // Unique names per run, so a run never reaches another run's containers.
    const suffix = randomUUID().slice(0, 8);
    const kafkaAlias = `bookoverflow-kafka-${suffix}`;
    const registryAlias = `bookoverflow-schema-registry-${suffix}`;

    network = await new Network().start();
    kafka = await startKafka(network, kafkaAlias);
    const brokers = brokersOf(kafka);
    await waitUntilBrokerReady(brokers);
    await createTopic(brokers, SUGGESTIONS_TOPIC);

    schemaRegistry = await startSchemaRegistry(network, registryAlias, kafkaAlias);

    project.provide('kafkaBrokers', brokers);
    project.provide('schemaRegistryUrl', schemaRegistryUrlOf(schemaRegistry));
  } catch (error) {
    await stop();
    throw error;
  }

  return stop;
}
