import type { AddressInfo } from 'node:net';
import type { Server } from 'node:http';
import { DiagramLoggerClient } from '@deployagram/logger-client';
import { useDeployagram } from '@deployagram/vitest';
import nock from 'nock';
import { afterAll, afterEach, beforeAll, describe, expect, inject, it } from 'vitest';
import { createBookOverflowServer } from '../src/book-overflow.js';
import { SuggestionPublisher } from '../src/suggestion-publisher.js';
import { createTopic, expectNoValue } from './support/kafka.js';
import { callRecordingInbound } from './support/inbound-call.js';

type ClassicBooksStub = ReturnType<typeof nock>;

/** ClassicBooks, as BookOverflow calls it. Nock stubs this address in-process. */
const CLASSIC_BOOKS_URL = 'http://localhost:9050';
const SCHEMA_FILE = new URL('../schemas/dont_forget_message.avsc', import.meta.url);

/** The topic this test publishes to. Only this test writes to it. */
const VALIDATION_TOPIC = 'BookOverflowValidationTopic';

describe('BookOverflowResourceTest', () => {
  let brokers: string[];
  let logger: DiagramLoggerClient;
  let publisher: SuggestionPublisher;
  let server: Server;
  let appUrl: string;
  let topic: string;

  // Finds the Collector that the run's global setup started. There is no Proxy: the test records its own inbound call.
  const deployagram = useDeployagram({
    name: 'BookOverflowResourceTest',
    environment: {
      proxy: false,
      loggerEnvironment: { KAFKA_BROKER_LOCATION_MODE: 'RUNTIME', SCHEMA_REGISTRY_LOCATION_MODE: 'RUNTIME' },
    },
  });

  beforeAll(async () => {
    brokers = inject('kafkaBrokers');
    const schemaRegistryUrl = inject('schemaRegistryUrl');
    logger = new DiagramLoggerClient({ baseUrl: deployagram.collectorUrl });

    // A topic of its own, so this test sees only what its own requests write. The plain topic is shared with
    // the test that publishes suggestions, and tests in one run can run in parallel.
    topic = VALIDATION_TOPIC;
    await createTopic(brokers, topic);

    publisher = new SuggestionPublisher({ brokers, schemaRegistryUrl, topic, schemaFile: SCHEMA_FILE });
    await publisher.connect();

    server = createBookOverflowServer({ classicBooksUrl: CLASSIC_BOOKS_URL, publisher });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    appUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  }, 180_000);

  afterEach(() => {
    nock.cleanAll();
  });

  afterAll(async () => {
    server?.close();
    await publisher?.disconnect();
  });

  it('rejectsARequestWithoutAnEmail', async () => {
    const classicBooks = givenClassicBooksHasABook();

    const response = await whenAReaderAsksWithoutAnEmail();

    thenTheRequestIsRejected(response);
    thenClassicBooksIsNotCalled(classicBooks);
    await thenNothingIsPublished();
  });

  // Given: ClassicBooks has a book, so a call to it would succeed. The stub is not recorded: it must not be called.
  function givenClassicBooksHasABook(): ClassicBooksStub {
    return nock(CLASSIC_BOOKS_URL).get('/ClassicBooks/random').reply(200, { name: 'Refactoring' });
  }

  // When: AppA calls BookOverflow over HTTP, with no email on the request.
  async function whenAReaderAsksWithoutAnEmail(): Promise<{ status: number; body: string }> {
    return callRecordingInbound(logger, { caller: 'AppA', callee: 'BookOverflow' }, new URL(`${appUrl}/BookOverflow/suggestion`));
  }

  // Then: BookOverflow answers 400, and says the email is required.
  function thenTheRequestIsRejected(response: { status: number; body: string }): void {
    expect(response.status).toBe(400);
    expect(JSON.parse(response.body)).toEqual({ message: 'The email parameter is required' });
  }

  // Then: BookOverflow does not ask ClassicBooks for a book.
  function thenClassicBooksIsNotCalled(classicBooks: ClassicBooksStub): void {
    expect(classicBooks.isDone()).toBe(false);
  }

  // Then: nothing is written to the topic.
  async function thenNothingIsPublished(): Promise<void> {
    await expectNoValue(brokers, topic);
  }
});
