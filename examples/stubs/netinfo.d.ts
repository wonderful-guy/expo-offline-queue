// Minimal stub of @react-native-community/netinfo.
declare module '@react-native-community/netinfo' {
  export interface NetInfoState {
    type: string;
    isConnected: boolean | null;
    isInternetReachable: boolean | null;
    details: unknown;
  }
  const NetInfo: {
    fetch(requestedInterface?: string): Promise<NetInfoState>;
    addEventListener(listener: (state: NetInfoState) => void): () => void;
  };
  export default NetInfo;
}
