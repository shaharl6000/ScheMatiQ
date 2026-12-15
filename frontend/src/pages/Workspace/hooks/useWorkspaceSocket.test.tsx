import React, { act, useState } from 'react';
import { createRoot, type Root } from 'react-dom/client';

import type {
  PaginatedData,
  ReextractionOperationStatus,
  ScheMatiQStatus,
  WebSocketMessage,
} from '@/types';
import type { SheetId, WorkspaceReextractionState } from '../types';

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const mockGetReextractionStatus = jest.fn<
  Promise<ReextractionOperationStatus>,
  [string, string]
>();

const mockWsHandlers = new Set<(message: WebSocketMessage) => void>();
const mockWsConnect = jest.fn();
const mockWsDisconnect = jest.fn();

jest.mock('@/constants', () => ({
  WS_DISCONNECTED_REFRESH_INTERVAL: 60_000,
}));

jest.mock('@/services/api', () => ({
  schemaAPI: {
    getReextractionStatus: (...args: [string, string]) => mockGetReextractionStatus(...args),
  },
}));

jest.mock('@/services/websocket', () => ({
  __esModule: true,
  default: {
    addMessageHandler: (handler: (message: WebSocketMessage) => void) => {
      mockWsHandlers.add(handler);
    },
    removeMessageHandler: (handler: (message: WebSocketMessage) => void) => {
      mockWsHandlers.delete(handler);
    },
    connect: (...args: unknown[]) => mockWsConnect(...args),
    disconnect: (...args: unknown[]) => mockWsDisconnect(...args),
  },
}));

import { useWorkspaceSocket } from './useWorkspaceSocket';

function emitWs(message: WebSocketMessage) {
  Array.from(mockWsHandlers).forEach((handler) => handler(message));
}

describe('useWorkspaceSocket re-extraction lifecycle and polling fallback', () => {
  let container: HTMLDivElement;
  let root: Root;

  beforeEach(() => {
    jest.useFakeTimers();
    mockWsHandlers.clear();
    mockGetReextractionStatus.mockReset();
    mockWsConnect.mockReset();
    mockWsDisconnect.mockReset();
    container = document.createElement('div');
    root = createRoot(container);
  });

  afterEach(() => {
    act(() => {
      root.unmount();
    });
    jest.useRealTimers();
  });

  it('settles via 2500ms status poll when WS misses reextraction_completed and does not double-fire on late WS event', async () => {
    const refresh = jest.fn().mockResolvedValue(undefined);
    const refreshSilent = jest.fn().mockResolvedValue(undefined);
    const setActiveSheet = jest.fn<void, [SheetId]>();
    const toast = jest.fn();
    const onReextractionStart = jest.fn();
    const onReextractionSettled = jest.fn<void, [PaginatedData]>();
    const onReextractionDiscard = jest.fn();

    let currentReextraction = null as WorkspaceReextractionState | null;
    let setExternalReextraction = null as React.Dispatch<
      React.SetStateAction<WorkspaceReextractionState | null>
    > | null;

    function Harness({ sessionId }: { sessionId: string }) {
      const [reextraction, setReextraction] = useState<WorkspaceReextractionState | null>({
        operationId: 'op-missed-ws',
        columns: ['outcome', 'dosage'],
        progress: 0.2,
        processedDocuments: 1,
        totalDocuments: 5,
      });
      currentReextraction = reextraction;
      setExternalReextraction = setReextraction;

      useWorkspaceSocket({
        sessionId,
        reextraction,
        refresh,
        refreshSilent,
        setActiveSheet,
        setReextraction,
        toast,
        onReextractionStart,
        onReextractionSettled,
        onReextractionDiscard,
      });
      return null;
    }

    mockGetReextractionStatus.mockResolvedValue({
      operation_id: 'op-missed-ws',
      session_id: 'session-1',
      status: 'completed',
      progress: 1,
      columns: ['outcome', 'dosage'],
      processed_documents: 5,
      total_documents: 5,
    });

    act(() => {
      root.render(<Harness sessionId="session-1" />);
    });

    expect(onReextractionStart).toHaveBeenCalledTimes(1);
    expect(currentReextraction?.operationId).toBe('op-missed-ws');
    expect(setExternalReextraction).not.toBeNull();

    await act(async () => {
      jest.advanceTimersByTime(2500);
      await Promise.resolve();
    });

    expect(mockGetReextractionStatus).toHaveBeenCalledTimes(1);
    expect(mockGetReextractionStatus).toHaveBeenCalledWith('session-1', 'op-missed-ws');
    expect(currentReextraction).toBeNull();
    expect(refresh).toHaveBeenCalledTimes(1);
    expect(refresh).toHaveBeenCalledWith({
      silent: true,
      onCommitted: onReextractionSettled,
    });
    expect(toast).toHaveBeenCalledTimes(1);
    expect(toast).toHaveBeenCalledWith(
      expect.objectContaining({
        title: 'Re-extraction completed',
      }),
    );

    // A late/duplicate WebSocket completion for the same operationId must be ignored.
    act(() => {
      emitWs({
        type: 'reextraction_completed',
        data: {
          operation_id: 'op-missed-ws',
          columns: ['outcome', 'dosage'],
          status: 'success',
        },
      });
    });

    expect(refresh).toHaveBeenCalledTimes(1);
    expect(toast).toHaveBeenCalledTimes(1);
  });

  it('clears reextraction and refreshes with onReextractionSettled when status poll returns 404 (cleaned up)', async () => {
    const refresh = jest.fn().mockResolvedValue(undefined);
    const refreshSilent = jest.fn().mockResolvedValue(undefined);
    const setActiveSheet = jest.fn<void, [SheetId]>();
    const toast = jest.fn();
    const onReextractionStart = jest.fn();
    const onReextractionSettled = jest.fn<void, [PaginatedData]>();

    let currentReextraction: WorkspaceReextractionState | null = null;

    function Harness() {
      const [reextraction, setReextraction] = useState<WorkspaceReextractionState | null>({
        operationId: 'op-cleaned-up',
        columns: ['colA'],
        progress: 0.5,
        processedDocuments: 2,
        totalDocuments: 4,
      });
      currentReextraction = reextraction;

      useWorkspaceSocket({
        sessionId: 'session-404',
        reextraction,
        refresh,
        refreshSilent,
        setActiveSheet,
        setReextraction,
        toast,
        onReextractionStart,
        onReextractionSettled,
      });
      return null;
    }

    mockGetReextractionStatus.mockRejectedValue({
      response: { status: 404 },
    });

    act(() => {
      root.render(<Harness />);
    });

    await act(async () => {
      jest.advanceTimersByTime(2500);
      await Promise.resolve();
    });

    expect(mockGetReextractionStatus).toHaveBeenCalledWith('session-404', 'op-cleaned-up');
    expect(currentReextraction).toBeNull();
    expect(refresh).toHaveBeenCalledTimes(1);
    expect(refresh).toHaveBeenCalledWith({
      silent: true,
      onCommitted: onReextractionSettled,
    });
    // Exact terminal outcome is unknown on 404 cleanup, so no toast should fire.
    expect(toast).not.toHaveBeenCalled();
  });

  it('calls onReextractionStart once when HTTP sets reextraction before WS reextraction_started arrives', () => {
    const refresh = jest.fn().mockResolvedValue(undefined);
    const refreshSilent = jest.fn().mockResolvedValue(undefined);
    const setActiveSheet = jest.fn<void, [SheetId]>();
    const toast = jest.fn();
    const onReextractionStart = jest.fn();

    let setExternalReextraction: React.Dispatch<
      React.SetStateAction<WorkspaceReextractionState | null>
    > | null = null;

    function Harness() {
      const [reextraction, setReextraction] = useState<WorkspaceReextractionState | null>(null);
      setExternalReextraction = setReextraction;

      useWorkspaceSocket({
        sessionId: 'session-dedup',
        reextraction,
        refresh,
        refreshSilent,
        setActiveSheet,
        setReextraction,
        toast,
        onReextractionStart,
      });
      return null;
    }

    act(() => {
      root.render(<Harness />);
    });

    expect(onReextractionStart).not.toHaveBeenCalled();

    // Simulate HTTP startReextraction setting state first (e.g. before WS event or while WS is down).
    act(() => {
      setExternalReextraction!({
        operationId: 'op-http-first',
        columns: ['colA'],
        progress: 0,
        processedDocuments: 0,
        totalDocuments: 3,
      });
    });

    expect(onReextractionStart).toHaveBeenCalledTimes(1);

    // Subsequent WS reextraction_started for the same operation_id must NOT re-snapshot / clear history again.
    act(() => {
      emitWs({
        type: 'reextraction_started',
        data: {
          operation_id: 'op-http-first',
          columns: ['colA'],
          total_documents: 3,
        },
      });
    });

    expect(onReextractionStart).toHaveBeenCalledTimes(1);
  });

  it('transitions Workspace status from Schema to Extraction on schema_completed, extraction progress, and row_completed', () => {
    const refresh = jest.fn().mockResolvedValue(undefined);
    const refreshSilent = jest.fn().mockResolvedValue(undefined);
    const setActiveSheet = jest.fn<void, [SheetId]>();
    const toast = jest.fn();

    let currentStatus = null as ScheMatiQStatus | null;

    function Harness() {
      const [reextraction, setReextraction] = useState<WorkspaceReextractionState | null>(null);
      const [status, setStatus] = useState<ScheMatiQStatus | null>({
        session_id: 'session-pipe',
        status: 'processing',
        progress: 0.5,
        current_step: 'Running',
        steps_completed: 3,
        total_steps: 7,
        schema_completed: false,
        columns_discovered: 0,
        total_documents: 0,
        processed_documents: 0,
      });
      currentStatus = status;

      useWorkspaceSocket({
        sessionId: 'session-pipe',
        reextraction,
        refresh,
        refreshSilent,
        setActiveSheet,
        setReextraction,
        setStatus,
        toast,
      });
      return null;
    }

    act(() => {
      root.render(<Harness />);
    });

    // Normal schema discovery progress tick stays on Schema stage and only refreshes rows.
    act(() => {
      emitWs({
        type: 'progress',
        data: {
          session_id: 'session-pipe',
          status: 'processing',
          current_step: 'Discovering schema...',
          progress: 0.4,
        },
      });
    });
    expect(currentStatus?.schema_completed).toBe(false);
    expect(refresh).not.toHaveBeenCalled();
    expect(refreshSilent).toHaveBeenCalledTimes(1);

    // schema_completed transitions status to Extraction and triggers a full refresh.
    act(() => {
      emitWs({
        type: 'schema_completed',
        data: {
          query: 'test',
          columns: [],
          total_columns: 10,
        },
      });
    });
    expect(currentStatus?.schema_completed).toBe(true);
    expect(currentStatus?.columns_discovered).toBe(10);
    expect(refresh).toHaveBeenCalledTimes(1);
    expect(refresh).toHaveBeenLastCalledWith({ silent: true });

    // row_completed keeps Extraction active and updates live document counts without full refresh churn.
    act(() => {
      emitWs({
        type: 'row_completed',
        data: {
          row_index: 19,
          total_rows: 50,
          completed_at: '2026-12-15T11:00:00Z',
        },
      });
    });
    expect(currentStatus?.processed_documents).toBe(19);
    expect(currentStatus?.total_documents).toBe(50);
    expect(refresh).toHaveBeenCalledTimes(1);
    expect(refreshSilent).toHaveBeenCalledTimes(2);

    // stopped/error trigger a full refresh so the stepper exits processing state.
    act(() => {
      emitWs({
        type: 'stopped',
        data: {
          schema_saved: true,
          data_rows_saved: 19,
          message: 'Stopped',
        },
      });
    });
    expect(refresh).toHaveBeenCalledTimes(2);
  });

  it('ignores row_completed from chat merge/rename and from non-pipeline statuses', () => {
    const refresh = jest.fn().mockResolvedValue(undefined);
    const refreshSilent = jest.fn().mockResolvedValue(undefined);
    let currentStatus = null as ScheMatiQStatus | null;

    function Harness() {
      const [reextraction, setReextraction] = useState<WorkspaceReextractionState | null>(null);
      const [status, setStatus] = useState<ScheMatiQStatus | null>({
        session_id: 'session-idle',
        status: 'processing_documents',
        progress: 0.5,
        current_step: 'processing_documents',
        steps_completed: 0,
        total_steps: 1,
        schema_completed: false,
        columns_discovered: 3,
        total_documents: 4,
        processed_documents: 1,
      });
      currentStatus = status;
      useWorkspaceSocket({
        sessionId: 'session-idle',
        reextraction,
        refresh,
        refreshSilent,
        setActiveSheet: jest.fn(),
        setReextraction,
        setStatus,
        toast: jest.fn(),
      });
      return null;
    }

    act(() => {
      root.render(<Harness />);
    });

    act(() => {
      // Upload processor: row_index is a row position, status is not 'processing'.
      emitWs({
        type: 'row_completed',
        data: { row_index: 57, total_rows: 4, completed_at: '2026-12-15T11:00:00Z' },
      });
      // Chat merge/rename: no row_index at all.
      emitWs({
        type: 'row_completed',
        data: { operation: 'merge_units', target_unit: 'x' } as unknown as WebSocketMessage['data'],
      });
    });

    expect(currentStatus?.schema_completed).toBe(false);
    expect(currentStatus?.processed_documents).toBe(1);
    expect(currentStatus?.total_documents).toBe(4);
    expect(refreshSilent).toHaveBeenCalledTimes(2);
  });

  it('also transitions status to Extraction on progress("Extracting values") even if schema_completed was missed', () => {
    const refresh = jest.fn().mockResolvedValue(undefined);
    const refreshSilent = jest.fn().mockResolvedValue(undefined);
    const setActiveSheet = jest.fn<void, [SheetId]>();
    const toast = jest.fn();

    let currentStatus = null as ScheMatiQStatus | null;

    function Harness() {
      const [reextraction, setReextraction] = useState<WorkspaceReextractionState | null>(null);
      const [status, setStatus] = useState<ScheMatiQStatus | null>({
        session_id: 'session-pipe-2',
        status: 'processing',
        progress: 0.5,
        current_step: 'Running',
        steps_completed: 3,
        total_steps: 7,
        schema_completed: false,
        columns_discovered: 0,
        total_documents: 0,
        processed_documents: 0,
      });
      currentStatus = status;

      useWorkspaceSocket({
        sessionId: 'session-pipe-2',
        reextraction,
        refresh,
        refreshSilent,
        setActiveSheet,
        setReextraction,
        setStatus,
        toast,
      });
      return null;
    }

    act(() => {
      root.render(<Harness />);
    });

    act(() => {
      emitWs({
        type: 'progress',
        data: {
          session_id: 'session-pipe-2',
          status: 'processing',
          current_step: 'Extracting values',
          progress: 0.0,
        },
      });
    });

    expect(currentStatus?.schema_completed).toBe(true);
    expect(refresh).toHaveBeenCalledTimes(1);
    expect(refresh).toHaveBeenLastCalledWith({ silent: true });
  });
});
