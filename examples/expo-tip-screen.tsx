// An Expo screen that records a tip while the network is flaky.
// Typechecked with `npm run typecheck` against small stubs in ./stubs; it is
// not part of the build.
import AsyncStorage from '@react-native-async-storage/async-storage';
import NetInfo from '@react-native-community/netinfo';
import * as Crypto from 'expo-crypto';
import { AppState, FlatList, Pressable, Text, View } from 'react-native';
import {
  appStateAdapter,
  asyncStorageAdapter,
  createQueue,
  netInfoAdapter,
  PermanentError,
} from 'expo-offline-queue';
import type { FailedJob, JobContext, PendingJob } from 'expo-offline-queue';
import { OfflineQueueProvider, useOfflineQueue } from 'expo-offline-queue/react';

const API_URL = 'https://api.example.com';

type CreateTip = { workerId: string; amountCents: number; currency: 'USD' };

const handlers = {
  async createTip(tip: CreateTip, { idempotencyKey, signal }: JobContext) {
    const res = await fetch(`${API_URL}/tips`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': idempotencyKey },
      body: JSON.stringify(tip),
      signal,
    });
    // 4xx (except timeout and rate limit) will not get better on retry.
    if (res.status >= 400 && res.status < 500 && res.status !== 408 && res.status !== 429) {
      throw new PermanentError(`Tip rejected with ${res.status}`);
    }
    if (!res.ok) throw new Error(`Server returned ${res.status}`);
  },
};

// One queue for the whole app, created at module scope.
export const queue = createQueue({
  storage: asyncStorageAdapter(AsyncStorage),
  network: netInfoAdapter(NetInfo),
  appState: appStateAdapter(AppState),
  handlers,
  generateId: Crypto.randomUUID,
  maxAttempts: 8,
  timeoutMs: 20_000,
});

function TipScreen({ workerId }: { workerId: string }) {
  const { enqueue, pending, failed, isOnline, isFlushing, retry, discard } =
    useOfflineQueue<typeof handlers>();

  const sendTip = (amountCents: number) =>
    enqueue(
      'createTip',
      { workerId, amountCents, currency: 'USD' },
      {
        // Tips to one worker are sent in the order they were made.
        groupKey: `worker:${workerId}`,
        // A double tap is a no-op while the first tip is still in the queue.
        dedupeKey: `tip:${workerId}:${amountCents}`,
      },
    );

  return (
    <View style={{ padding: 24 }}>
      <Text>{isOnline ? (isFlushing ? 'Sending...' : 'Online') : 'Offline. Tips will send when you reconnect.'}</Text>

      {[300, 500, 1000].map((cents) => (
        <Pressable key={cents} onPress={() => void sendTip(cents)} style={{ padding: 12 }}>
          <Text>Tip ${(cents / 100).toFixed(2)}</Text>
        </Pressable>
      ))}

      <Text style={{ marginTop: 24, fontWeight: '600' }}>Waiting to send</Text>
      <FlatList<PendingJob>
        data={pending}
        keyExtractor={(job) => job.id}
        renderItem={({ item }) => (
          <Text>
            {formatTip(item.payload)} {item.status === 'running' ? '(sending)' : `(attempt ${item.attempts + 1})`}
          </Text>
        )}
        ListEmptyComponent={<Text>Nothing pending.</Text>}
      />

      <Text style={{ marginTop: 24, fontWeight: '600' }}>Failed</Text>
      <FlatList<FailedJob>
        data={failed}
        keyExtractor={(job) => job.id}
        renderItem={({ item }) => (
          <View>
            <Text>
              {formatTip(item.payload)}: {item.lastError.message}
            </Text>
            <Pressable onPress={() => void retry(item.id)}>
              <Text>Retry</Text>
            </Pressable>
            <Pressable onPress={() => void discard(item.id)}>
              <Text>Discard</Text>
            </Pressable>
          </View>
        )}
      />
    </View>
  );
}

function formatTip(payload: unknown): string {
  const tip = payload as CreateTip;
  return `$${(tip.amountCents / 100).toFixed(2)} to ${tip.workerId}`;
}

export default function App() {
  return (
    <OfflineQueueProvider queue={queue}>
      <TipScreen workerId="worker_123" />
    </OfflineQueueProvider>
  );
}
