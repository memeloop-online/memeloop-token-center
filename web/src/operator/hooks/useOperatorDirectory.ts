import { useOperatorResource } from './useOperatorResource';
import type { DirectoryAttemptBridge } from './directoryAttemptBridge';

/** The caller supplies only a validated identity key; pending attempts stay private. */
export function useOperatorDirectory<T>(
  identityKey: string,
  attempt: DirectoryAttemptBridge<T>,
  load: (signal: AbortSignal) => Promise<T>,
  fallbackMessage: string,
) {
  return useOperatorResource(Boolean(identityKey), identityKey,
    signal => attempt.take(identityKey) ?? load(signal), fallbackMessage);
}
