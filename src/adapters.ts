import type { AppStateAdapter, NetworkAdapter } from './types.js';

/** The fields of a @react-native-community/netinfo state this library reads. */
export interface NetInfoStateLike {
  isConnected: boolean | null;
  isInternetReachable?: boolean | null;
}

/** The subset of the @react-native-community/netinfo module this library uses. */
export interface NetInfoLike {
  fetch(): Promise<NetInfoStateLike>;
  addEventListener(listener: (state: NetInfoStateLike) => void): () => void;
}

/**
 * Offline only when NetInfo is sure: `isConnected === false` or
 * `isInternetReachable === false`. `null` means "not known yet" and counts as
 * online, so an unknown state never parks the queue forever. A wrong guess
 * only costs one failed attempt and a backoff.
 */
export function isOnlineState(state: NetInfoStateLike): boolean {
  return state.isConnected !== false && state.isInternetReachable !== false;
}

/**
 *   import NetInfo from '@react-native-community/netinfo';
 *   const network = netInfoAdapter(NetInfo);
 */
export function netInfoAdapter(netInfo: NetInfoLike): NetworkAdapter {
  return {
    async isOnline() {
      return isOnlineState(await netInfo.fetch());
    },
    subscribe(listener) {
      let last: boolean | undefined;
      return netInfo.addEventListener((state) => {
        const online = isOnlineState(state);
        if (online === last) return;
        last = online;
        listener(online);
      });
    },
  };
}

/** The subset of React Native's AppState this library uses. */
export interface AppStateLike {
  currentState: string | null;
  addEventListener(type: 'change', listener: (state: string) => void): { remove(): void };
}

/**
 * Fires when the app moves to "active" from any other state.
 *
 *   import { AppState } from 'react-native';
 *   const appState = appStateAdapter(AppState);
 */
export function appStateAdapter(appState: AppStateLike): AppStateAdapter {
  return {
    onForeground(listener) {
      let previous = appState.currentState;
      const subscription = appState.addEventListener('change', (state) => {
        if (state === 'active' && previous !== 'active') listener();
        previous = state;
      });
      return () => subscription.remove();
    },
  };
}
