# expo-offline-queue

[![CI](https://github.com/wonderful-guy/expo-offline-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/wonderful-guy/expo-offline-queue/actions/workflows/ci.yml)

A persistent job queue for React Native and Expo that retries requests on a flaky network without ever applying them twice.

A phone on a bad connection sends "create tip", the server charges the card, and the response never arrives. A naive retry sends the request again and the customer is charged twice. This queue creates an idempotency key when the job is enqueued, writes it to storage together with the job, and sends that same key on every attempt, including attempts after the app was killed and reopened. The server sees one key and applies the action once.

## Install

```sh
npm install github:wonderful-guy/expo-offline-queue
```

(Not published to npm yet.)

## Usage

```tsx
import AsyncStorage from '@react-native-async-storage/async-storage';
import NetInfo from '@react-native-community/netinfo';
import { AppState, Button } from 'react-native';
import { createQueue, asyncStorageAdapter, netInfoAdapter, appStateAdapter, PermanentError, type JobContext } from 'expo-offline-queue';
import { useOfflineQueue } from 'expo-offline-queue/react';

const handlers = {
  async createTip(tip: { workerId: string; amountCents: number }, { idempotencyKey, signal }: JobContext) {
    const headers = { 'Content-Type': 'application/json', 'Idempotency-Key': idempotencyKey };
    const res = await fetch('https://api.example.com/tips', { method: 'POST', headers, body: JSON.stringify(tip), signal });
    if (res.status === 422) throw new PermanentError('Invalid tip'); // goes to the failed list
    if (!res.ok) throw new Error(`HTTP ${res.status}`); // retried with backoff, same key
  },
};
export const queue = createQueue({
  storage: asyncStorageAdapter(AsyncStorage),
  network: netInfoAdapter(NetInfo),
  appState: appStateAdapter(AppState),
  handlers,
});

function TipButton({ workerId }: { workerId: string }) { // rendered inside <OfflineQueueProvider queue={queue}>
  const { enqueue, pending } = useOfflineQueue<typeof handlers>();
  const tip = () => enqueue('createTip', { workerId, amountCents: 500 }, { groupKey: workerId, dedupeKey: `tip:${workerId}` });
  return <Button title={`Tip $5 (${pending.length} waiting)`} onPress={tip} />;
}
```

A full screen with pending and failed lists is in [examples/expo-tip-screen.tsx](examples/expo-tip-screen.tsx). On the server, store the key and return the first result for repeats. [express-idempotency](https://github.com/wonderful-guy/node-payments-toolkit/tree/main/packages/express-idempotency) does that for Express.

## API

From `expo-offline-queue`:

| Export | What it does |
| --- | --- |
| `createQueue(options)` | Creates the queue. Options: `storage`, `handlers`, `network?`, `appState?`, `backoff?` (`baseMs`, `maxMs`, `factor`, `jitter`), `maxAttempts?` (8), `isRetryable?(err, job)`, `concurrency?` (1), `timeoutMs?`, `storageKey?`, `version?`, `migrate?`, `now?`, `random?`, `generateId?`. |
| `queue.start()` / `queue.stop()` | Load jobs from storage and start processing. Stop aborts running attempts without recording them. |
| `queue.enqueue(type, payload, { groupKey?, dedupeKey?, idempotencyKey? })` | Resolves once the job is on disk. Rejects (and queues nothing) if the write fails. |
| `queue.retry(id)` / `queue.discard(id)` | Move a failed job back to the queue with the same key, or drop it. |
| `queue.cancel(id)` | Remove a pending or running job and abort its signal. |
| `queue.flush()` | Run waiting jobs now, ignoring backoff. Called on reconnect and on foreground. |
| `queue.on(event, fn)` | Events: `enqueued`, `started`, `succeeded`, `retryScheduled`, `failed`, `drained`, `quarantined`, `error`. Returns an unsubscribe function. |
| `queue.subscribe(fn)` / `queue.getSnapshot()` | `{ pending, failed, isOnline, isFlushing, isStarted }` for `useSyncExternalStore`. |
| `memoryStorage()`, `asyncStorageAdapter(AsyncStorage)` | Storage adapters. Any object with `getItem`, `setItem`, `removeItem` (sync or async) works. |
| `netInfoAdapter(NetInfo)`, `appStateAdapter(AppState)` | Network and foreground adapters. You pass the module in, so neither package is a dependency. |
| `PermanentError` | Throw it from a handler to skip retries. |
| `computeBackoff(attempt, options, random?)` | The delay formula, exported for tests and UI. |

From `expo-offline-queue/react` (React 18+ as an optional peer):

| Export | What it does |
| --- | --- |
| `<OfflineQueueProvider queue autoStart?>` | Provides the queue and calls `start()` on mount. |
| `useOfflineQueue<typeof handlers>()` | `{ enqueue, pending, failed, isOnline, isFlushing, isStarted, retry, discard, cancel, flush }`. |

## Design notes

- **At least once, applied once.** A job is removed only after its handler resolves, so it can run more than once (a lost response, a kill mid-request). The key is created at enqueue, persisted before the job can run, and never regenerated, so every repeat is the same request to the server. Jobs that were `running` when the app died are retried on the next `start()` with that key. The attempt counter is saved before each attempt, so a crash loop still ends in the failed list.
- **Storage writes are serialized.** The in-memory state is the source of truth after the first load. Every change schedules a write of the whole state through one chain, so two writes never overlap and a slow early write cannot land after a later one. Changes made while a write is waiting share it. There is no read-modify-write on storage, so two enqueues racing cannot lose each other.
- **FIFO per group.** Jobs with the same `groupKey` run one at a time in enqueue order. A head that is backing off blocks its group, and a head that failed for good keeps blocking it until you `retry` or `discard` it, because "update tip" should not run after "create tip" was rejected. Jobs without a group, or in other groups, keep going.
- **Bad data is quarantined, not fatal.** Stored state carries a format and a `version`. Invalid JSON, a malformed job, a newer version, or a failed `migrate` moves the raw string to `<storageKey>:quarantine:<time>`, emits `quarantined`, and starts empty. Nothing is silently deleted. A storage read error is different: `start()` rejects, because guessing could drop jobs.
- **Offline means paused.** The queue runs nothing while `NetInfo` says offline (an unknown state counts as online). Reconnect and foreground run waiting jobs right away instead of waiting out the backoff. Backoff is exponential with jitter, so phones that reconnect together do not retry in lockstep.
- **What it does not do.** Nothing runs while the app is killed or suspended. Jobs wait until the next launch. To send them in the background, call `queue.start()` from a task registered with [expo-background-task](https://docs.expo.dev/versions/latest/sdk/background-task/); that is the next step and is not built in. Payloads are stored in plain text, so keep card data and secrets out of them, and use one queue per storage key.

## Run it locally

### macOS

Install Node 22 (`brew install node@22` or `nvm install 22`), then:

```sh
git clone https://github.com/wonderful-guy/expo-offline-queue.git
cd expo-offline-queue
npm install
npm test
npm run build
```

### Windows (PowerShell)

Install Node 22 (`winget install OpenJS.NodeJS.LTS`), then:

```powershell
git clone https://github.com/wonderful-guy/expo-offline-queue.git
cd expo-offline-queue
npm install
npm test
npm run build
```

### Linux

Install Node 22 (via [nvm](https://github.com/nvm-sh/nvm) or NodeSource), then:

```sh
git clone https://github.com/wonderful-guy/expo-offline-queue.git
cd expo-offline-queue
npm install
npm test
npm run build
```

## Author

Built by Roman Baranov. [LinkedIn](https://www.linkedin.com/in/deserwantus) · [Portfolio](https://wonderful-guy.github.io) · [GitHub](https://github.com/wonderful-guy)

## License

MIT © Roman Baranov
