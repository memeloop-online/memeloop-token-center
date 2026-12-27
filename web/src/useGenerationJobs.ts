import { useCallback, useLayoutEffect, useRef, useState } from 'react';
import { ApiError, api, apiRequestInit } from './api';
import type { GenerationAsset } from './types';
import { GenerationActionRegistry, isTerminalGenerationStatus } from './self/generationConcurrency';

/**
 * Shared generation job lifecycle: the list read is the single source of truth,
 * the drawer derives from the selected id, and cancel/download actions share one
 * abortable registry. Changing `identity` (credential, tenant, write target) or
 * unmounting aborts every in-flight request, so stale work can never write back.
 */
export function useGenerationJobs<Job extends { job_id: string; status: string }>({ identity, credential, listPath, jobPath, assetPath, errorMessage }: {
  identity: string;
  credential: string;
  listPath: string;
  jobPath: (job: Job) => string;
  assetPath: (job: Job, asset: GenerationAsset) => string;
  errorMessage: (reason: unknown) => string;
}) {
  const [jobs, setJobs] = useState<Job[]>([]);
  const [selectedId, setSelectedId] = useState<string>();
  const [loading, setLoading] = useState(true);
  const [loadError, setLoadError] = useState('');
  const [cancellingIds, setCancellingIds] = useState<Set<string>>(() => new Set());
  const [lastCancellationId, setLastCancellationId] = useState<string>();
  const request = useRef({ credential, listPath, jobPath, assetPath, errorMessage });
  request.current = { credential, listPath, jobPath, assetPath, errorMessage };
  const listController = useRef<AbortController | undefined>(undefined);
  const listPromise = useRef<Promise<void> | undefined>(undefined);
  const actions = useRef(new GenerationActionRegistry());

  const abortList = useCallback(() => {
    listController.current?.abort();
    listController.current = undefined;
    listPromise.current = undefined;
    setLoading(false);
  }, []);

  // Concurrent callers (refresh control, active job selection, polling) share
  // the in-flight read instead of racing duplicate requests.
  const refresh = useCallback((): Promise<void> => {
    if (listPromise.current) return listPromise.current;
    const controller = new AbortController();
    listController.current = controller;
    setLoading(true);
    const promise = (async () => {
      try {
        const next = await api<Job[]>(request.current.listPath, request.current.credential, { signal: controller.signal });
        if (controller.signal.aborted) return;
        setJobs(next);
        setSelectedId((id) => (id && !next.some((job) => job.job_id === id) ? undefined : id));
        setLoadError('');
      } catch (reason) {
        if (!controller.signal.aborted) setLoadError(request.current.errorMessage(reason));
      } finally {
        if (listController.current === controller) {
          listController.current = undefined;
          listPromise.current = undefined;
          setLoading(false);
        }
      }
    })();
    listPromise.current = promise;
    return promise;
  }, []);

  useLayoutEffect(() => {
    setJobs([]);
    setSelectedId(undefined);
    setLoadError('');
    setCancellingIds(new Set());
    setLastCancellationId(undefined);
    if (request.current.credential.trim()) void refresh();
    else setLoading(false);
    return () => {
      abortList();
      actions.current.abortAll();
    };
  }, [identity, refresh, abortList]);

  const cancel = useCallback(async (job: Job): Promise<boolean> => {
    const actionKey = `cancel:${job.job_id}`;
    const controller = actions.current.begin(actionKey);
    if (!controller) return false;
    setCancellingIds((ids) => new Set(ids).add(job.job_id));
    setLastCancellationId(undefined);
    try {
      const cancelled = await api<Job>(request.current.jobPath(job), request.current.credential, { method: 'DELETE', signal: controller.signal });
      if (controller.signal.aborted) return false;
      // The cancellation settled: any in-flight list read is now stale.
      abortList();
      setJobs((current) => {
        const existing = current.find((candidate) => candidate.job_id === cancelled.job_id);
        // A late DELETE must not overwrite a newer terminal state.
        if (existing && isTerminalGenerationStatus(existing.status)) return current;
        return current.map((candidate) => (candidate.job_id === cancelled.job_id ? cancelled : candidate));
      });
      setLastCancellationId(cancelled.job_id);
      return true;
    } catch (reason) {
      if (!controller.signal.aborted) throw reason;
      return false;
    } finally {
      actions.current.finish(actionKey, controller);
      if (!controller.signal.aborted) setCancellingIds((ids) => {
        const next = new Set(ids);
        next.delete(job.job_id);
        return next;
      });
    }
  }, [abortList]);

  const download = useCallback(async (job: Job, asset: GenerationAsset): Promise<void> => {
    const actionKey = `download:${job.job_id}:${asset.asset_id}`;
    const controller = actions.current.begin(actionKey);
    if (!controller) return;
    try {
      const path = request.current.assetPath(job, asset);
      const response = await fetch(path, apiRequestInit(path, request.current.credential, { signal: controller.signal }));
      if (controller.signal.aborted) return;
      if (!response.ok) throw new ApiError(`HTTP ${response.status}`, response.status);
      const blob = await response.blob();
      if (controller.signal.aborted) return;
      const objectUrl = URL.createObjectURL(blob);
      const link = document.createElement('a');
      link.href = objectUrl;
      link.download = asset.filename;
      link.click();
      URL.revokeObjectURL(objectUrl);
    } catch (reason) {
      if (!controller.signal.aborted) throw reason;
    } finally {
      actions.current.finish(actionKey, controller);
    }
  }, []);

  const selected = selectedId ? jobs.find((job) => job.job_id === selectedId) : undefined;
  const lastCancellation = lastCancellationId ? jobs.find((job) => job.job_id === lastCancellationId) : undefined;
  return { jobs, selected, setSelectedId, loading, loadError, cancellingIds, refresh, cancel, download, lastCancellation };
}
