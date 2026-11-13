# Deployagram Node.js BookOverflow demo (Vitest, Nock)

The Node.js version of the Java BookOverflow app in `deployagram-quarkus-bookoverflow-avro-demo`. It listens for
HTTP requests for a book recommendation, asks ClassicBooks over HTTP for a book, publishes the suggestion to Kafka as
an Avro message, and responds to the original request with the book.

## The application

- `GET /BookOverflow/suggestion?email=…` (the HTTP server) returns a book, as JSON.
- It calls `GET /ClassicBooks/random` (the HTTP client), with `Accept: application/json`.
- It publishes `{ email, suggestion }` to `SuppliedSuggestionsTopic` as an Avro message. The schema is
  `schemas/dont_forget_message.avsc`, the Java demo's schema, registered with the Confluent Schema Registry.

The HTTP request and response match the Java demo. The application uses only Node's built-in `http` server, and
`fetch` for the client.

## Tests

```bash
npm install
npm test
```

Docker must be running. The `.env` file holds the licence key and cloud credentials, and the `.deployagram` licence file goes in this folder. See [Licence](#licence). The Collector must be in runtime
configuration mode, so the test can point it at its Kafka broker and Schema Registry.

The run starts Kafka and Schema Registry once, in `test/deployagram.global-setup.ts`, before any test file. The
service tests (`test/book-overflow.test.ts` and `test/book-overflow-validation.test.ts`) run the application in the
test process. It then calls the application over HTTP, as AppA does, and checks the response, and the Avro message
on the topic. Three things are recorded to the Collector:

| Call | How it is recorded |
|---|---|
| AppA → BookOverflow (the HTTP call) | The test records it itself (`test/support/inbound-call.ts`) |
| BookOverflow → ClassicBooks (the HTTP client) | `@deployagram/nock`, which records the Nock stub |
| BookOverflow → Kafka (the produced message) | `@deployagram/kafkajs`, which reports each acknowledged record |

There is no Proxy, so no Proxy is started. The Collector is found or started by `@deployagram/vitest`, with
`proxy: false`.

The tests call the application over HTTP and check the Kafka topic. There are no unit tests: the Java demos have none,
and the error paths are covered by the service tests.

## Decisions

- **The inbound call is recorded by the test.** The Java tests record AppA's call through the Proxy. Nock sees
  only the application's outbound calls, so the test records its own call to BookOverflow.

- **Kafka producer instrumentation.** `recordProducedMessages` in `@deployagram/kafkajs` wraps the producer's
  `send`, and reports each acknowledged record to the Collector. It mirrors the Java producer interceptor.

- **Vitest runs `afterEach` hooks in reverse order.** The recorder's flush is registered after the Deployagram
  adapter's hooks, so it runs first, and each test's entries land in its own marker.

- **The plain topic name.** BookOverflow publishes to `SuppliedSuggestionsTopic`, as the Java BookOverflow demo does.
  The Don't Forget demo uses the org-qualified name, because it consumes a topic published by another organisation.

- **Kafka image.** `apache/kafka-native` does not work with testcontainers' Kafka module, which starts the broker
  with `/etc/confluent/docker/run`. That script is only in Confluent's images, so the tests use
  `confluentinc/cp-kafka:7.6.1` in KRaft mode.

## Licence

The tests need a Deployagram licence. The licence is not in this repository. Get your own at [deployagram.com](https://deployagram.com), then put these two local files in this folder. Git ignores both:

- `.env` with `DEPLOYAGRAM_LICENSE_KEY=<your key>`, and the cloud credentials if the tests use them
- `.deployagram`, the licence file that comes with your key

Without a licence the Proxy or Collector stops at start-up, and the tests fail.
