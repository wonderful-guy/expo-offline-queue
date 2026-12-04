// Minimal stub of the react-native APIs used by the example, so it typechecks
// without installing React Native. Signatures follow the real package.
declare module 'react-native' {
  import type { ComponentType, ReactElement, ReactNode } from 'react';

  type AppStateStatus = 'active' | 'background' | 'inactive' | 'unknown' | 'extension';
  interface NativeEventSubscription {
    remove(): void;
  }
  export const AppState: {
    currentState: AppStateStatus;
    addEventListener(
      type: 'change' | 'memoryWarning' | 'blur' | 'focus',
      listener: (state: AppStateStatus) => void,
    ): NativeEventSubscription;
  };

  type Style = Record<string, string | number>;
  export const View: ComponentType<{ style?: Style; children?: ReactNode }>;
  export const Text: ComponentType<{ style?: Style; children?: ReactNode }>;
  export const Pressable: ComponentType<{
    onPress?: () => void;
    disabled?: boolean;
    style?: Style;
    children?: ReactNode;
  }>;
  export function FlatList<T>(props: {
    data: readonly T[];
    keyExtractor: (item: T) => string;
    renderItem: (info: { item: T; index: number }) => ReactElement | null;
    ListEmptyComponent?: ReactElement;
  }): ReactElement;
}
