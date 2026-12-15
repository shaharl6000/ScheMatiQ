import { type ChangeEvent, Fragment, useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useNavigate, useParams, useSearchParams } from 'react-router-dom';
import { type HotTableClass } from '@handsontable/react';

import {
  ArrowUpDown,
  Bot,
  Check,
  ChevronDown,
  Columns3,
  Download,
  FileText,
  FileUp,
  FolderPlus,
  Keyboard,
  Layers,
  Loader2,
  MoreVertical,
  PanelLeft,
  Plus,
  Redo2,
  RotateCw,
  Rows3,
  Save,
  Search,
  Sparkles,
  Table2,
  Undo2,
  X,
} from 'lucide-react';

import { Button } from '@/components/ui/button';
import { Alert, AlertDescription } from '@/components/ui/alert';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Progress } from '@/components/ui/progress';
import { Tooltip, TooltipContent, TooltipTrigger } from '@/components/ui/tooltip';
import { useToast } from '@/components/ui/use-toast';
import { CostBreakdown } from '@/components/CostBreakdown/CostBreakdown';
import StatsDashboard from '@/components/StatsDashboard/StatsDashboard';
import ScheMatiQMonitor from '@/components/ScheMatiQMonitor/ScheMatiQMonitor';
import DocumentViewer from '@/components/DocumentViewer/DocumentViewer';
import DocumentPreview from '@/components/DocumentViewer/DocumentPreview';
import DocumentUpload from '@/components/DocumentUpload/DocumentUpload';
import SkippedDocumentsBanner from '@/components/DataTable/SkippedDocumentsBanner';
import { ViewModeToggle } from '@/components/ViewMode/ViewModeToggle';
import MissingDocumentsSection from '@/components/SchemaEditor/MissingDocumentsSection';
import TableFeedbackWidget from '@/components/TableFeedbackWidget/TableFeedbackWidget';
import api, { configAPI, loadAPI, schematiqAPI, unitsAPI, describeSkippedAttachments } from '@/services/api';
import { rememberProject } from '@/utils/recentProjects';
import { saveBlobAs } from '@/utils/saveFile';
import type {
  ColumnInfo,
  CostEstimate,
  DataRow,
  FigureExcerpt,
  PaginatedData,
  ScheMatiQConfig,
  ScheMatiQStatus,
  SchemaData,
  TextExcerpt,
  VisualizationSession,
} from '@/types';
import type { DocumentListResponse } from '@/types/unit';

import { applyPatches, enablePatches, produceWithPatches } from 'immer';

import { ChatPanel } from './chat/ChatPanel';
import { ColumnInspectorDrawer } from './ColumnInspectorDrawer';
import {
  DATA_LOAD_RETRY_BASE_MS,
  DATA_LOAD_RETRY_MAX_MS,
  emptyData,
  EMPTY_DATA_RECHECK_MS,
  SILENT_REFRESH_MIN_INTERVAL_MS,
  SHEETS,
  WORKSPACE_ROW_LIMIT,
  WORKSPACE_UNIT_LIMIT,
  LEGACY_CELL_FORMATS_STORAGE_KEY,
  cellFormatsStorageKey,
  LEGACY_COMPACT_ROWS_STORAGE_KEY,
  ROW_DENSITY_STORAGE_KEY,
  columnWidthsStorageKey,
} from './constants';
import { DataLoadErrorBanner } from './DataLoadErrorBanner';
import { DataMissingBanner } from './DataMissingBanner';
import { RowLimitBanner } from './RowLimitBanner';
import { useEditHistory } from './hooks/useEditHistory';
import {
  buildExportFilename,
  categoryAllowedKeys,
  chainDataCommittedCallbacks,
  dataEquals,
  diffPaginatedData,
  documentDisplayName,
  formatCost,
  formatWorkspaceChromeStatus,
  isOffListValue,
  nextRowDensity,
  parseStoredRowDensity,
  patchDataCell,
  schemaFromLoadSession,
  selectionArea,
  selectionsEqual,
  statusFromLoadSession,
} from './helpers';
import { NewProjectDialog } from './NewProjectDialog';
import { PendingRerunBanner } from './PendingRerunBanner';
import { PipelineStepper } from './PipelineStepper';
import { CiteDialog } from './CiteDialog';
import { CommandPalette, type CommandPaletteItem } from './CommandPalette';
import { InlineSearchBar, type SearchMatch } from './InlineSearchBar';
import { KeyboardShortcutsDialog } from './KeyboardShortcutsDialog';
import { ProjectDetailsDialog } from './ProjectDetailsDialog';
import ReportIssueDialog from '@/components/ReportIssueDialog/ReportIssueDialog';
import { SpreadsheetChrome } from './SpreadsheetChrome';
import { StartHub } from './StartHub';
import { useAddDocuments } from './hooks/useAddDocuments';
import { useReextraction } from './hooks/useReextraction';
import { useWorkspaceLayout } from './hooks/useWorkspaceLayout';
import { useWorkspaceSocket } from './hooks/useWorkspaceSocket';
import { SpreadsheetSurface, type SheetSearchApi } from './SpreadsheetSurface';
import type {
  CellFormatMap,
  CellUpdate,
  RowDensity,
  SheetId,
  SheetSelection,
  TableDisplayOptions,
  WorkspaceSessionMode,
} from './types';

import './Workspace.css';

// immer's patch APIs are opt-in and must be enabled once before use (undo stack).
enablePatches();

// Long enough to absorb a burst of single-cell edits, short enough that the
// server round-trip still feels immediate.
const EDIT_REFRESH_COALESCE_MS = 400;

type RefreshDataOptions = {
  silent?: boolean;
  force?: boolean;
  // Set only by the automatic re-check in applyData: accept a zero-row payload
  // even when the grid is currently showing rows.
  acceptEmpty?: boolean;
  // Invoked with the row data once it is actually committed to state --
  // carried through a deferred (cell-editor-open) or empty-recheck fetch too,
  // not just an immediate commit -- so a caller can act on the authoritative
  // payload without racing React's async state update.
  onCommitted?: (data: PaginatedData) => void;
};

// Opens a "Save as" dialog (folder + name) where the browser supports it, and
// falls back to a plain download elsewhere. Returns false if the user cancelled.
async function downloadAs(path: string, filename: string): Promise<boolean> {
  return saveBlobAs(filename, async () => {
    const response = await api.get(path, { responseType: 'blob' });
    return new Blob([response.data]);
  });
}

// v2: align default became 'start' (direction-aware). See the migration in
// the tableDisplay initializer.
const TABLE_DISPLAY_STORAGE_KEY = 'workspace.tableDisplay.v2';
const LEGACY_TABLE_DISPLAY_STORAGE_KEY = 'workspace.tableDisplay';

function Workspace() {
  const { sessionId } = useParams();
  const navigate = useNavigate();
  const [searchParams] = useSearchParams();
  const requestedMode: WorkspaceSessionMode = searchParams.get('mode') === 'load' ? 'load' : 'schematiq';
  const { toast } = useToast();
  const importInputRef = useRef<HTMLInputElement | null>(null);
  const hotTableRef = useRef<HotTableClass | null>(null);
  // Active "Find in table" term. Held in a ref (not state) because it is only
  // read by the grid's beforeViewRender hook (to re-apply the highlight after
  // re-renders) and cleared by the grid's Escape shortcut -- it never needs to
  // trigger a React render itself. `null` when no search is active.
  const activeSearchTermRef = useRef<string | null>(null);
  const sheetSearchApiRef = useRef<SheetSearchApi | null>(null);
  const [activeSheet, setActiveSheet] = useState<SheetId>('data');
  const [sessionMode, setSessionMode] = useState<WorkspaceSessionMode>(requestedMode);
  // Mirror sessionMode in a ref so refresh() can read and flip the active mode
  // inline (load -> schematiq promotion, schematiq -> load fallback, or route
  // query-param switches) without closing over sessionMode in its useCallback
  // dependencies — which previously re-created refresh and triggered a second
  // full refresh() right after the inline fetch had already completed.
  const sessionModeRef = useRef<WorkspaceSessionMode>(requestedMode);
  const updateSessionMode = useCallback((next: WorkspaceSessionMode) => {
    sessionModeRef.current = next;
    setSessionMode(next);
  }, []);
  const [projectDialogOpen, setProjectDialogOpen] = useState(false);
  const [detailsDialogOpen, setDetailsDialogOpen] = useState(false);
  const [reportOpen, setReportOpen] = useState(false);
  const [citeOpen, setCiteOpen] = useState(false);
  const [status, setStatus] = useState<ScheMatiQStatus | null>(null);
  const [session, setSession] = useState<VisualizationSession | null>(null);
  const [schema, setSchema] = useState<SchemaData | null>(null);
  const [data, setData] = useState<PaginatedData>(emptyData);
  const [dataView, setDataView] = useState<'by_document' | 'by_unit'>('by_document');
  const [unitData, setUnitData] = useState<PaginatedData>(emptyData);
  const [documents, setDocuments] = useState<DocumentListResponse | null>(null);
  const [config, setConfig] = useState<ScheMatiQConfig | null>(null);
  const [developerMode, setDeveloperMode] = useState(false);
  const [costEstimate, setCostEstimate] = useState<CostEstimate | null>(null);
  const [flatSortMode, setFlatSortMode] = useState(false);
  const [inlineSearchOpen, setInlineSearchOpen] = useState(false);
  const [inlineSearchQuery, setInlineSearchQuery] = useState('');
  const [inlineSearchMatches, setInlineSearchMatches] = useState<SearchMatch[]>([]);
  const [inlineSearchIndex, setInlineSearchIndex] = useState(0);
  const [commandPaletteOpen, setCommandPaletteOpen] = useState(false);
  const [estimatingCost, setEstimatingCost] = useState(false);
  const [costDialogOpen, setCostDialogOpen] = useState(false);
  const [obsUnitReviewAlert, setObsUnitReviewAlert] = useState(false);
  const [loading, setLoading] = useState(false);
  // Separate from `loading`: structure (status/schema) is ready and the grid
  // chrome is shown, but the heavy row payload is still streaming in. Lets the
  // full-screen overlay clear early so the user sees the project has opened.
  const [dataLoading, setDataLoading] = useState(false);
  const [importingProject, setImportingProject] = useState(false);
  const [tableDisplay, setTableDisplay] = useState<TableDisplayOptions>(() => {
    const defaults: TableDisplayOptions = {
      fontFamily: 'Inter',
      fontSize: 12,
      bold: false,
      italic: false,
      underline: false,
      strikethrough: false,
      align: 'start',
    };
    try {
      const saved = localStorage.getItem(TABLE_DISPLAY_STORAGE_KEY);
      if (saved) return { ...defaults, ...JSON.parse(saved) };
      // Saves from before direction-aware alignment stored the old default
      // 'left', which would pin Hebrew/Arabic cells to the left. Carry the
      // other options over once and reset only that legacy default.
      const legacy = localStorage.getItem(LEGACY_TABLE_DISPLAY_STORAGE_KEY);
      if (legacy) {
        const parsed = { ...defaults, ...JSON.parse(legacy) };
        if (parsed.align === 'left') parsed.align = 'start';
        return parsed;
      }
    } catch {
      // Ignore malformed local display preferences.
    }
    return defaults;
  });
  // Per-project cell formatting (bold, italic, ...), loaded when the session
  // changes. See cellFormatsStorageKey.
  const [cellFormats, setCellFormats] = useState<CellFormatMap>({});
  const [formatVersion, setFormatVersion] = useState(0);
  // Resolves a visual (selected) cell to its stable format key. Set by
  // SpreadsheetSurface, which owns the grid's row identity.
  const cellFormatKeyRef = useRef<((visualRow: number, visualCol: number) => string | null) | null>(null);
  // Undo/redo stack for reversible edits (formatting + cell-value edits),
  // following the Command pattern; each entry owns its inverse and forward.
  const [historyCounts, setHistoryCounts] = useState({ undo: 0, redo: 0 });
  const editHistory = useEditHistory(100, (undo, redo) => {
    setHistoryCounts((prev) => (prev.undo === undo && prev.redo === redo ? prev : { undo, redo }));
  });
  // Slide-over Column Inspector drawer state.
  const [columnInspector, setColumnInspector] = useState<{
    open: boolean;
    mode: 'create' | 'edit';
    columnName: string | null;
  }>({ open: false, mode: 'edit', columnName: null });
  const healthJumpCursorRef = useRef<Record<string, number>>({});
  // Bumped only when authoritative server data is applied (applyData /
  // flushDeferredData), never on an optimistic cell edit. The By Unit view keys
  // its refetch off this instead of `data` so an optimistic edit, which mutates
  // `data` synchronously before its PUT persists, cannot trigger a unit refetch
  // that races the write and briefly reverts the typed value.
  const [dataServerVersion, setDataServerVersion] = useState(0);
  const [sheetSelection, setSheetSelection] = useState<SheetSelection>(null);
  const [showSourcePanel, setShowSourcePanel] = useState(false);
  // Grounding excerpts of the currently selected data cell, highlighted in the
  // source panel so the user can see every place the value came from.
  const [groundingHighlights, setGroundingHighlights] = useState<TextExcerpt[] | null>(null);
  // Figure citations of the currently selected data cell (if any) — when set,
  // the source panel shows these figure images alongside the source document.
  const [selectedFigures, setSelectedFigures] = useState<FigureExcerpt[] | null>(null);
  // Bumped on each grounded-cell click so the source panel re-scrolls to the
  // highlight even when the excerpt set is unchanged (same cell clicked again).
  const [groundingScrollNonce, setGroundingScrollNonce] = useState(0);
  // View-only re-attach of source files for the data-sheet source panel. Bumping
  // the token re-probes the preview so a freshly uploaded file resolves.
  const [sourceDocReloadToken, setSourceDocReloadToken] = useState(0);
  const [attachingSourceDocs, setAttachingSourceDocs] = useState(false);
  const sourceDocInputRef = useRef<HTMLInputElement | null>(null);
  const {
    chatWidth,
    setChatWidth,
    isDraggingDivider,
    startDividerDrag,
    viewportWidth,
    isStacked,
    isChatCollapsed,
    setIsChatCollapsed,
  } = useWorkspaceLayout();

  // Carries `onCommitted` alongside the deferred payload so a caller that
  // deferred through a cell-editor-open window still gets notified once
  // `flushDeferredData` actually commits it (see applyData/flushDeferredData).
  const deferredDataRef = useRef<{ data: PaginatedData; onCommitted?: (data: PaginatedData) => void } | null>(null);
  // Mirrors `data` for callbacks that must read the current rows without
  // depending on `data` itself, which would otherwise change identity (and
  // tear down/reconnect the websocket) on every optimistic edit.
  const dataRef = useRef(data);
  useEffect(() => { dataRef.current = data; }, [data]);
  // Row fetches can overlap (websocket-driven polls, post-edit refreshes,
  // structural refreshes) and resolve out of order. Each fetch takes a
  // sequence number; a response older than the last one applied is dropped so
  // stale rows never overwrite newer ones. The session id is captured too, so
  // a fetch still in flight when the user switches projects (the route reuses
  // this component) never lands in the new project.
  const sessionIdRef = useRef(sessionId);
  sessionIdRef.current = sessionId;
  const dataFetchSeqRef = useRef(0);
  const dataAppliedSeqRef = useRef(0);
  // Last server payload committed to the grid (optimistic edits excluded), so
  // dataServerVersion is bumped only when the server rows actually changed.
  const lastServerDataRef = useRef<PaginatedData | null>(null);
  // Snapshot of `data` taken right before a background rewrite (re-extraction,
  // fill-empty-cells) starts, so the rewrite can be diffed into one undo step
  // once it settles. See onReextractionStart/onReextractionSettled below.
  const reextractionSnapshotRef = useRef<PaginatedData | null>(null);
  // Live reference to SpreadsheetSurface's applyCellUpdates, so the
  // reextraction undo/redo command can replay through the same
  // optimistic-patch/persist/refresh pipeline manual edits use.
  const applyCellUpdatesRef = useRef<((updates: CellUpdate[]) => void) | null>(null);
  // Filled by SpreadsheetSurface with its undoable column delete (see the prop there).
  const deleteColumnsRef = useRef<((names: string[]) => void) | null>(null);
  const cancelChatPendingRef = useRef<(() => Promise<boolean>) | null>(null);
  // Row count of the payload currently rendered in the grid. Written eagerly on
  // every commit and re-synced from state below, so a refresh can tell "the
  // table really is empty" apart from "this response came back empty while the
  // grid is showing rows".
  const dataRowCountRef = useRef(0);
  const unitDataRowCountRef = useRef(0);
  const emptyRecheckTimerRef = useRef<number | null>(null);
  const emptyRecheckOnCommittedRef = useRef<((data: PaginatedData) => void) | undefined>(undefined);
  const refreshDataRef = useRef<((options?: RefreshDataOptions) => Promise<void>) | null>(null);
  // Surfaced 503 from the table-data endpoint: rows exist in storage but could
  // not be read. Everything else (network blips during background polls) stays
  // silent, exactly as before.
  const [dataLoadError, setDataLoadError] = useState<string | null>(null);
  const [dataRetrying, setDataRetrying] = useState(false);
  const dataRetryTimerRef = useRef<number | null>(null);
  const dataRetryAttemptRef = useRef(0);

  const clearEmptyRecheck = useCallback(() => {
    emptyRecheckOnCommittedRef.current = undefined;
    if (emptyRecheckTimerRef.current == null) return;
    window.clearTimeout(emptyRecheckTimerRef.current);
    emptyRecheckTimerRef.current = null;
  }, []);

  const clearDataRetryTimer = useCallback(() => {
    if (dataRetryTimerRef.current == null) return;
    window.clearTimeout(dataRetryTimerRef.current);
    dataRetryTimerRef.current = null;
  }, []);

  // A successful data fetch clears the surfaced error and resets the backoff,
  // whether it came from a scheduled retry, the manual button, or any ordinary
  // refresh that happened to land first.
  const noteDataFetchSuccess = useCallback(() => {
    dataRetryAttemptRef.current = 0;
    clearDataRetryTimer();
    setDataLoadError(null);
  }, [clearDataRetryTimer]);

  // The backend answers 503 on the data endpoints only when the session's own
  // statistics record rows, no data file resolved locally, and the rows are
  // present in remote storage — i.e. hydration failed, not "the table is
  // empty". That is the one failure worth telling the user about, and it is
  // retryable by construction. Other errors keep today's behaviour: the rows
  // already on screen stay put and nothing is shown.
  const noteDataFetchError = useCallback((err: unknown) => {
    const response = (err as { response?: { status?: number; data?: { detail?: unknown } } })?.response;
    if (response?.status !== 503) return;
    const detail = typeof response.data?.detail === 'string' ? response.data.detail : '';
    setDataLoadError(detail || 'Table data could not be loaded right now.');
    if (dataRetryTimerRef.current != null) return; // a retry is already scheduled
    const attempt = dataRetryAttemptRef.current;
    const delay = Math.min(DATA_LOAD_RETRY_BASE_MS * 2 ** attempt, DATA_LOAD_RETRY_MAX_MS);
    dataRetryAttemptRef.current = attempt + 1;
    dataRetryTimerRef.current = window.setTimeout(() => {
      dataRetryTimerRef.current = null;
      void refreshDataRef.current?.({ silent: true });
    }, delay);
  }, []);

  const retryDataLoad = useCallback(async () => {
    clearDataRetryTimer();
    setDataRetrying(true);
    try {
      await refreshDataRef.current?.({ silent: true });
    } finally {
      setDataRetrying(false);
    }
  }, [clearDataRetryTimer]);

  const cancelChatPendingIfAny = useCallback(async (): Promise<boolean> => {
    if (!cancelChatPendingRef.current) return true;
    return cancelChatPendingRef.current();
  }, []);

  const isCellEditorOpen = useCallback(() => {
    const editor = hotTableRef.current?.hotInstance?.getActiveEditor?.();
    return Boolean(editor?.isOpened?.());
  }, []);

  const commitData = useCallback((
    nextData: PaginatedData,
    onCommitted?: (data: PaginatedData) => void,
    forceVersionBump?: boolean,
  ) => {
    dataRowCountRef.current = nextData.rows.length;
    const serverChanged = !lastServerDataRef.current || !dataEquals(lastServerDataRef.current, nextData);
    lastServerDataRef.current = nextData;
    setData((current) => (dataEquals(current, nextData) ? current : nextData));
    // Only a real server-side change should refetch the By Unit view; a no-op
    // poll during extraction used to trigger one unit fetch per event.
    // Post-edit refreshes always bump: the optimistic patch also wrote unitData,
    // and when the save failed the server rows equal lastServerDataRef, so
    // without the bump By Unit would keep showing the unsaved value.
    if (serverChanged || forceVersionBump) setDataServerVersion((v) => v + 1);
    onCommitted?.(nextData);
  }, []);

  // A zero-row payload arriving while the grid is showing rows is almost always
  // transient rather than a real empty table: the backend rewrites a session's
  // JSONL data file in place (truncate, then write), so a fetch landing inside
  // that window reads a half-written file and returns 200 with zero rows. The
  // grid takes its columns from the schema and its rows from this payload, so
  // applying it renders as "headers with no data". Keep the rows already on
  // screen and re-check once; a table that really is empty is confirmed by the
  // re-check and applied then. Nothing is committed on the skipped attempt, so
  // dataServerVersion is not bumped and no By Unit refetch is triggered either.
  const scheduleEmptyRecheck = useCallback((onCommitted?: (data: PaginatedData) => void) => {
    emptyRecheckOnCommittedRef.current = chainDataCommittedCallbacks(
      emptyRecheckOnCommittedRef.current,
      onCommitted,
    );
    if (emptyRecheckTimerRef.current != null) return;
    emptyRecheckTimerRef.current = window.setTimeout(() => {
      emptyRecheckTimerRef.current = null;
      const chained = emptyRecheckOnCommittedRef.current;
      emptyRecheckOnCommittedRef.current = undefined;
      void refreshDataRef.current?.({ silent: true, acceptEmpty: true, onCommitted: chained });
    }, EMPTY_DATA_RECHECK_MS);
  }, []);

  const applyData = useCallback(
    (nextData: PaginatedData, opts?: RefreshDataOptions) => {
      // Background polls defer while the inline editor is open so a mid-edit
      // fetch cannot clobber what the user is typing. Post-edit refreshes pass
      // force so the persisted value is always applied.
      if (opts?.silent && !opts?.force && isCellEditorOpen()) {
        // A later deferred fetch (e.g. an unrelated silent poll) can land
        // before the editor closes and this one is flushed. Carry forward
        // any onCommitted already waiting rather than overwrite it outright,
        // so an earlier caller (e.g. a reextraction's undo recorder) still
        // gets notified once the eventual commit happens -- chaining both if
        // this fetch brought its own callback too.
        const onCommitted = chainDataCommittedCallbacks(
          deferredDataRef.current?.onCommitted,
          opts?.onCommitted,
        );
        deferredDataRef.current = { data: nextData, onCommitted };
        return;
      }
      if (!opts?.acceptEmpty && nextData.rows.length === 0 && dataRowCountRef.current > 0) {
        deferredDataRef.current = null;
        scheduleEmptyRecheck(opts?.onCommitted);
        return;
      }
      deferredDataRef.current = null;
      commitData(nextData, opts?.onCommitted, opts?.force);
    },
    [commitData, isCellEditorOpen, scheduleEmptyRecheck],
  );

  const flushDeferredData = useCallback(() => {
    const pending = deferredDataRef.current;
    if (!pending) return;
    deferredDataRef.current = null;
    if (pending.data.rows.length === 0 && dataRowCountRef.current > 0) {
      scheduleEmptyRecheck(pending.onCommitted);
      return;
    }
    commitData(pending.data, pending.onCommitted);
  }, [commitData, scheduleEmptyRecheck]);

  // Start a row fetch: returns a token that applyFetchedData checks before
  // the response is used (see dataFetchSeqRef above).
  const beginDataFetch = useCallback(() => ({
    seq: ++dataFetchSeqRef.current,
    sessionId: sessionIdRef.current,
  }), []);

  const applyFetchedData = useCallback(
    (token: { seq: number; sessionId: string | undefined }, nextData: PaginatedData, opts?: RefreshDataOptions) => {
      // The user switched projects while this fetch was in flight.
      if (token.sessionId !== sessionIdRef.current) return;
      if (token.seq < dataAppliedSeqRef.current) {
        // A dropped post-edit refresh still owes By Unit its refetch (see
        // commitData): the newer payload may equal lastServerDataRef.
        if (opts?.force) setDataServerVersion((v) => v + 1);
        // A newer response was already applied. Drop these rows, but a caller
        // waiting on the commit (e.g. the re-extraction undo recorder) still
        // gets the newer payload, which reflects at least as recent a state.
        if (!opts?.onCommitted) return;
        if (deferredDataRef.current) {
          deferredDataRef.current = {
            ...deferredDataRef.current,
            onCommitted: chainDataCommittedCallbacks(deferredDataRef.current.onCommitted, opts.onCommitted),
          };
        } else if (emptyRecheckTimerRef.current != null) {
          // The newer response came back empty and is waiting on its re-check,
          // so nothing newer than lastServerDataRef has been committed yet.
          // Wait for the re-check's commit instead of reporting the older rows
          // (the undo recorder would diff against pre-rewrite data).
          scheduleEmptyRecheck(opts.onCommitted);
        } else if (lastServerDataRef.current) {
          opts.onCommitted(lastServerDataRef.current);
        }
        return;
      }
      dataAppliedSeqRef.current = token.seq;
      noteDataFetchSuccess();
      applyData(nextData, opts);
    },
    [applyData, noteDataFetchSuccess, scheduleEmptyRecheck],
  );

  // Fetch row data only — no status/schema/session churn. Used after cell edits
  // and for background polls so a refresh cannot re-render the grid from stale
  // React state while the network round-trip is still in flight.
  const refreshData = useCallback(async (options?: RefreshDataOptions) => {
    if (!sessionId) return;
    // Read the mode from the ref (like refresh does): a load -> schematiq
    // promotion must switch endpoints immediately, and depending on the
    // sessionMode state re-created this callback and re-subscribed the socket.
    const fetchData = sessionModeRef.current === 'load'
      ? () => loadAPI.getData(sessionId, 0, WORKSPACE_ROW_LIMIT)
      : () => schematiqAPI.getData(sessionId, 0, WORKSPACE_ROW_LIMIT);
    const token = beginDataFetch();
    // Keep the rows already on screen when the fetch fails instead of blanking
    // the grid. The columns come from the schema, so falling back to emptyData
    // here is exactly what leaves the user looking at headers with no data.
    // A 503 additionally raises the retry banner (see noteDataFetchError).
    const nextData = await fetchData().catch((err) => {
      if (token.sessionId === sessionIdRef.current) noteDataFetchError(err);
      return null;
    });
    if (!nextData) return;
    applyFetchedData(token, nextData, options);
  }, [applyFetchedData, beginDataFetch, noteDataFetchError, sessionId]);

  // The re-check scheduled by applyData needs the current refreshData without
  // making applyData depend on it (they are mutually recursive by design).
  useEffect(() => {
    refreshDataRef.current = refreshData;
  }, [refreshData]);

  // Every edit refetches the whole page to confirm the write landed -- about
  // 986 kB for a 500-row session. applyCellUpdates already collapses a batch
  // paste into one refresh, but sequential single-cell edits each fired their
  // own, so typing through ten cells cost ten full pages.
  //
  // Coalesce on the trailing edge: the last edit of a burst is the one that
  // refreshes, and one always does. The verification is preserved -- it is
  // deferred by at most EDIT_REFRESH_COALESCE_MS, not skipped. Until it lands
  // the grid shows the optimistic value, which is already the case today
  // because the refresh was never synchronous.
  const editRefreshTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const refreshAfterEdit = useCallback(() => {
    if (editRefreshTimerRef.current) clearTimeout(editRefreshTimerRef.current);
    editRefreshTimerRef.current = setTimeout(() => {
      editRefreshTimerRef.current = null;
      void refreshData({ silent: true, force: true });
    }, EDIT_REFRESH_COALESCE_MS);
  }, [refreshData]);

  useEffect(() => () => {
    if (editRefreshTimerRef.current) clearTimeout(editRefreshTimerRef.current);
  }, []);

  const refreshSilent = useCallback(() => refreshData({ silent: true }), [refreshData]);

  // Background variant for websocket events and fallback polls: at most one
  // request in flight, at least SILENT_REFRESH_MIN_INTERVAL_MS between starts,
  // and one trailing request for everything that arrived meanwhile, so the
  // last event of a burst is always reflected. Stable identity (reads
  // refreshDataRef), so the socket subscription does not re-register.
  const silentRefreshStateRef = useRef<{
    inFlight: boolean;
    queued: boolean;
    timer: number | null;
    lastStart: number;
  }>({ inFlight: false, queued: false, timer: null, lastStart: 0 });

  const refreshSilentThrottled = useCallback(function scheduleSilentRefresh() {
    const state = silentRefreshStateRef.current;
    if (state.inFlight || state.timer != null) {
      state.queued = true;
      return;
    }
    const run = async () => {
      state.timer = null;
      state.queued = false;
      state.inFlight = true;
      state.lastStart = Date.now();
      try {
        await refreshDataRef.current?.({ silent: true });
      } finally {
        state.inFlight = false;
        if (state.queued) {
          state.queued = false;
          scheduleSilentRefresh();
        }
      }
    };
    const wait = Math.max(0, state.lastStart + SILENT_REFRESH_MIN_INTERVAL_MS - Date.now());
    if (wait === 0) {
      void run();
    } else {
      state.timer = window.setTimeout(() => { void run(); }, wait);
    }
  }, []);

  useEffect(() => () => {
    const state = silentRefreshStateRef.current;
    if (state.timer != null) window.clearTimeout(state.timer);
  }, []);

  // Refresh only the schema (column list) without reloading the row data, so an
  // action that changes columns but not the data — a column delete — does not
  // change the grid's data identity and reset its scroll position.
  const refreshSchemaOnly = useCallback(async () => {
    if (!sessionId) return;
    try {
      if (sessionMode === 'load') {
        const loadSession = await loadAPI.getSession(sessionId).catch(() => null);
        if (loadSession) setSchema(schemaFromLoadSession(loadSession));
      } else {
        const nextSchema = await schematiqAPI.getSchema(sessionId).catch(() => null);
        if (nextSchema) setSchema(nextSchema);
      }
    } catch {
      /* keep the current schema on a transient error */
    }
  }, [sessionId, sessionMode]);

  const applyOptimisticCellEdits = useCallback((
    edits: {
      identity: { rowName: string; sourceDocument?: string; rowIndex?: number };
      column: string;
      value: string;
    }[],
  ) => {
    if (edits.length === 0) return;
    deferredDataRef.current = null;
    // Fold every edit into ONE functional update so a whole afterChange batch
    // produces a single state transition. Doing N separate setData calls inside
    // Handsontable's synchronous afterChange (a non-React event) drove a render
    // cascade that exceeded React's update depth for multi-cell clears; a single
    // atomic patch makes a multi-cell clear behave like the single-cell path.
    const patch = (current: PaginatedData) =>
      edits.reduce((acc, e) => patchDataCell(acc, e.identity, e.column, e.value), current);
    setData(patch);
    setUnitData(patch);
  }, []);

  const refresh = useCallback(async (options?: { silent?: boolean; onCommitted?: (data: PaginatedData) => void }) => {
    if (!sessionId) return;
    const silent = Boolean(options?.silent);
    // The route reuses this component across projects. A structural response
    // that lands after the user switched projects must not overwrite the new
    // project's status/schema/session/config (rows are guarded separately by
    // applyFetchedData).
    const isStale = () => sessionIdRef.current !== sessionId;
    if (!silent) {
      setLoading(true);
    }
    // Fetch the lightweight structure (status/schema/config/session) first and
    // render it before the heavy row payload, so the full-screen overlay clears
    // as soon as the project's shell is on screen. The row/document payload is
    // fetched in a second phase tracked by `dataLoading`, which drives a subtle
    // inline indicator instead of blocking the whole view. `silent` refreshes
    // (WebSocket-driven background polls) keep the original single-phase load so
    // their behaviour is unchanged.
    const loadHeavy = async (
      fetchData: () => Promise<PaginatedData>,
      fetchDocuments: () => Promise<DocumentListResponse | null>,
    ) => {
      if (!silent) setDataLoading(true);
      const token = beginDataFetch();
      try {
        const [nextData, nextDocuments] = await Promise.all([
          // Keep the current rows if the fetch fails (null) rather than blanking
          // the grid with emptyData — e.g. a transient error during a
          // structural refresh right after a column delete. A 503 additionally
          // raises the retry banner (see noteDataFetchError).
          fetchData().catch((err) => {
            if (token.sessionId === sessionIdRef.current) noteDataFetchError(err);
            return null;
          }),
          fetchDocuments().catch(() => null),
        ]);
        if (token.sessionId !== sessionIdRef.current) return;
        if (nextData) applyFetchedData(token, nextData, options);
        setDocuments(nextDocuments);
      } finally {
        // A load for the project the user already left must not clear the
        // new project's "Loading rows" badge.
        if (!silent && !isStale()) setDataLoading(false);
      }
    };

    // Fetches for a session now known to be SCHEMATIQ-typed (either because
    // sessionMode already said so, or because a load-mode session was just
    // promoted after finishing an imported-project rediscovery — see
    // /load/rediscover and the promotion in schematiq_runner.py). Shared so
    // the promotion case below doesn't have to wait for a re-render before
    // reading from the right place.
    const fetchAsSchematiq = async () => {
      try {
        const [nextStatus, nextSchema, nextConfig, statsSession] = await Promise.all([
          schematiqAPI.getStatus(sessionId),
          schematiqAPI.getSchema(sessionId).catch(() => null),
          schematiqAPI.getConfig(sessionId).catch(() => null),
          loadAPI.getSession(sessionId).catch(() => null),
        ]);
        if (isStale()) return;
        setSessionMissing(false);
        setStatus(nextStatus);
        setSchema(nextSchema);
        setSession(statsSession);
        setConfig(nextConfig);
        if (!silent) setLoading(false);
        await loadHeavy(
          () => schematiqAPI.getData(sessionId, 0, WORKSPACE_ROW_LIMIT),
          () => unitsAPI.getDocuments(sessionId),
        );
      } catch (err) {
        const loadSession = await loadAPI.getSession(sessionId).catch(() => null);
        if (isStale()) return;
        if (!loadSession) {
          // Neither mode can resolve it: the session is gone, not mid-import.
          setSessionMissing(true);
          if (!silent) setLoading(false);
          return;
        }
        setSessionMissing(false);
        // Only demote to load mode when the backend says this really is an
        // imported (UPLOAD) session. A SCHEMATIQ session whose status call
        // failed (a transient 500/timeout) keeps its mode; demoting it made
        // refresh promote it back on the next pass, ping-ponging between modes.
        if (loadSession.type !== 'schematiq') updateSessionMode('load');
        setStatus(statusFromLoadSession(loadSession));
        setSchema(schemaFromLoadSession(loadSession));
        setSession(loadSession);
        setConfig(null);
        if (!silent) setLoading(false);
        await loadHeavy(
          () => loadAPI.getData(sessionId, 0, WORKSPACE_ROW_LIMIT),
          () => unitsAPI.getDocuments(sessionId),
        );
      }
    };

    try {
      if (sessionModeRef.current === 'load') {
        const loadSession = await loadAPI.getSession(sessionId).catch(() => null);
        if (isStale()) return;
        if (!loadSession) {
          setSessionMissing(true);
          if (!silent) setLoading(false);
          return;
        }
        // An imported session that just finished a schema-rediscovery run
        // (see useReextraction's loadAPI.rediscoverImported path) is promoted
        // server-side from UPLOAD to SCHEMATIQ on completion. Once that
        // happens, its rows live in schematiq_work/, not the load-mode data
        // dir — read it as a SCHEMATIQ session from here on instead of
        // rendering a stale/empty load-mode view.
        if (loadSession.type === 'schematiq') {
          updateSessionMode('schematiq');
          await fetchAsSchematiq();
          return;
        }
        setSessionMissing(false);
        setStatus(statusFromLoadSession(loadSession));
        setSchema(schemaFromLoadSession(loadSession));
        setSession(loadSession);
        setConfig(null);
        if (!silent) setLoading(false);
        await loadHeavy(
          () => loadAPI.getData(sessionId, 0, WORKSPACE_ROW_LIMIT),
          () => unitsAPI.getDocuments(sessionId),
        );
        return;
      }

      await fetchAsSchematiq();
    } finally {
      // Same for the full-screen overlay: a slow first load of the previous
      // project must not hide the new project's overlay while it is loading.
      // The session-reset effect clears both flags on every switch.
      if (!silent && !isStale()) {
        setLoading(false);
      }
    }
  }, [applyFetchedData, beginDataFetch, noteDataFetchError, sessionId, updateSessionMode]);

  const {
    addDocsFiles,
    addDocsUploading,
    addDocsProcessing,
    addDocsResult,
    addDocsError,
    addDocsNotice,
    addDocsPending,
    handleAddDocsFilesChange,
    uploadAddDocuments,
    addCloudDocuments,
    processAddDocuments,
  } = useAddDocuments({
    sessionId,
    documents,
    session,
    schema,
    refresh,
    setActiveSheet,
    toast,
  });

  // sessionMode reflects only the '?mode=load' URL param captured at page load,
  // not whether the session can actually be rediscovered. `documents`
  // (unitsAPI.getDocuments) counts the distinct _source_document NAMES carried
  // by the rows — a necessary but not sufficient signal: a project can
  // reference document names whose underlying files are not retrievable (a
  // dual-file import stores no raw documents; a bundle may ship without a
  // documents/ folder). This cheap check only gates the button's enabled
  // state; the actual file availability the pipeline needs is confirmed by the
  // precheck in startSchemaRediscovery (and, authoritatively, by the backend).
  const hasSourceDocuments = (documents?.totalDocuments ?? 0) > 0;

  // Whether the Monitor may start/resume a pipeline run. The backend type is
  // authoritative (only SCHEMATIQ sessions pass has_live_pipeline); until the
  // session record arrives, fall back to the URL-derived sessionMode.
  const canRunPipeline = session ? session.type === 'schematiq' : sessionMode === 'schematiq';

  // Summary the Monitor shows for an imported project instead of pipeline
  // phases. Excerpt companion columns are not schema columns of their own.
  const importedSummary = useMemo(() => ({
    columns: (schema?.schema ?? []).filter((c) => !c.name.toLowerCase().endsWith('_excerpt')).length,
    rows: data.total_count ?? 0,
    documents: documents?.totalDocuments ?? 0,
  }), [schema, data.total_count, documents?.totalDocuments]);

  const {
    canRediscoverSchema,
    pendingRerunKind,
    pendingSchemaColumns,
    rerunStarting,
    reextraction,
    setReextraction,
    reextractConfirm,
    setReextractConfirm,
    reextractAvailability,
    setReextractAvailability,
    reextractAvailabilityLoading,
    stoppingReextraction,
    clearPendingRerun,
    runReextractPrecheck,
    requestReextraction,
    confirmReextraction,
    fillEmptyCells,
    retryWrongCells,
    stopReextraction,
    startSchemaRediscovery,
    notifyEditFollowUp,
    runPendingEdits,
  } = useReextraction({
    sessionId,
    sessionMode,
    hasSourceDocuments,
    schema,
    refresh,
    setActiveSheet,
    cancelChatPendingIfAny,
    // Clear the columns as rediscovery starts so the Schema tab reflects the
    // reset right away. Keep observation_unit so the Observation Unit tab stays
    // populated (the backend preserves it across the rediscovery reset too).
    onRediscoveryStart: () => setSchema((prev) => (prev ? { ...prev, schema: [] } : prev)),
    toast,
  });

  // A background rewrite (re-extraction / fill-empty-cells) is starting:
  // snapshot the data as it stands right now, then drop the undo stack --
  // older manual edits may target values the rewrite is about to replace.
  const onReextractionStart = useCallback(() => {
    reextractionSnapshotRef.current = dataRef.current;
    editHistory.clear();
  }, [editHistory]);

  // The rewrite landed: diff the pre-rewrite snapshot against the freshly
  // committed data and, if anything actually changed, record it as one
  // undo/redo command -- the same way a manual multi-cell edit is recorded.
  const onReextractionSettled = useCallback((freshData: PaginatedData) => {
    const snapshot = reextractionSnapshotRef.current;
    reextractionSnapshotRef.current = null;
    if (!snapshot) return;
    const { updates, inverseUpdates } = diffPaginatedData(snapshot, freshData);
    if (updates.length === 0) return;
    editHistory.push({
      undo: () => applyCellUpdatesRef.current?.(inverseUpdates),
      redo: () => applyCellUpdatesRef.current?.(updates),
    });
  }, [editHistory]);

  // The rewrite failed: nothing was written, so discard the snapshot instead
  // of leaving it to be diffed against unrelated data later.
  const onReextractionDiscard = useCallback(() => {
    reextractionSnapshotRef.current = null;
  }, []);

  // The banner and the pipeline stepper both stay visible until the unit is
  // reviewed, so no extra transient toast is raised here.
  const onObservationUnitReady = useCallback(() => {
    setObsUnitReviewAlert(true);
  }, []);

  useWorkspaceSocket({
    sessionId,
    reextraction,
    refresh,
    refreshSilent: refreshSilentThrottled,
    setActiveSheet,
    setReextraction,
    setStatus,
    toast,
    onReextractionStart,
    onReextractionSettled,
    onReextractionDiscard,
    onObservationUnitReady,
  });

  useEffect(() => {
    if (status?.status === 'observation_unit_review') {
      setObsUnitReviewAlert(true);
    } else if (status?.status && status.status !== 'observation_unit_review') {
      setObsUnitReviewAlert(false);
    }
  }, [status?.status]);

  useEffect(() => {
    setProjectDialogOpen(false);
    updateSessionMode(requestedMode);
  }, [requestedMode, sessionId, updateSessionMode]);

  // Record every project opened in this browser so the New Project dialog can
  // offer a per-browser "recent projects" list. There is no server-side user
  // scoping, so this is intentionally local: it never surfaces other people's
  // projects. Ids that no longer resolve are pruned when the list is fetched.
  useEffect(() => {
    if (sessionId) rememberProject(sessionId);
  }, [sessionId]);

  // Mark the body while the Workspace is mounted so global toasts can be lifted
  // above the fixed bottombar (see Workspace.css). Scoped to this route only so
  // toast positioning elsewhere in the app is unaffected.
  useEffect(() => {
    document.body.setAttribute('data-workspace-active', 'true');
    return () => {
      document.body.removeAttribute('data-workspace-active');
    };
  }, []);

  // Fetch app-level developer mode so the table feedback widget can be hidden
  // for developers (parity with the classic flow).
  useEffect(() => {
    configAPI.getConfig()
      .then((cfg) => setDeveloperMode(Boolean(cfg?.developer_mode)))
      .catch(() => {});
  }, []);

  useEffect(() => {
    // Reset session-scoped view/data so a freshly imported/loaded session
    // never renders the previous session's sheet, schema, or rows.
    setActiveSheet('data');
    // Loading flags of the session we are leaving: its in-flight refresh no
    // longer clears them (see isStale in refresh), so reset them here. The new
    // session's own refresh (a later effect) sets them again.
    setLoading(false);
    setDataLoading(false);
    setData(emptyData);
    setSchema(null);
    setStatus(null);
    setSession(null);
    setSessionMissing(false);
    setDocuments(null);
    setConfig(null);
    setCostEstimate(null);
    setFlatSortMode(false);
    setInlineSearchOpen(false);
    setInlineSearchQuery('');
    setInlineSearchMatches([]);
    setInlineSearchIndex(0);
    setColumnInspector({ open: false, mode: 'edit', columnName: null });
    healthJumpCursorRef.current = {};
    setCostDialogOpen(false);
    setEstimatingCost(false);
    setObsUnitReviewAlert(false);
    setDataView('by_document');
    setUnitData(emptyData);
    setSheetSelection(null);
    setGroundingHighlights(null);
    setSelectedFigures(null);
    // The undo stack belongs to the session we are leaving.
    editHistory.clear();
    reextractionSnapshotRef.current = null;
    // Drop refresh bookkeeping tied to the session we are leaving, so a pending
    // re-check cannot apply the previous session's rows to the new one.
    dataRowCountRef.current = 0;
    unitDataRowCountRef.current = 0;
    deferredDataRef.current = null;
    clearEmptyRecheck();
    // Responses to fetches started for the previous session are ignored
    // (applyFetchedData checks the session), and its server payload must not
    // suppress the new session's first dataServerVersion bump.
    dataAppliedSeqRef.current = dataFetchSeqRef.current;
    lastServerDataRef.current = null;
    {
      const state = silentRefreshStateRef.current;
      if (state.timer != null) window.clearTimeout(state.timer);
      state.timer = null;
      state.queued = false;
    }
    // The retry loop belongs to the session we are leaving.
    dataRetryAttemptRef.current = 0;
    clearDataRetryTimer();
    setDataLoadError(null);
  }, [clearDataRetryTimer, clearEmptyRecheck, editHistory, sessionId]);

  useEffect(() => clearEmptyRecheck, [clearEmptyRecheck]);

  useEffect(() => clearDataRetryTimer, [clearDataRetryTimer]);

  // Belt-and-braces re-sync: every commit writes dataRowCountRef eagerly, this
  // keeps it correct for the paths that set `data` directly (optimistic edits).
  useEffect(() => {
    dataRowCountRef.current = data.rows.length;
  }, [data]);

  // Lazily fetch the observation-unit-grouped data when the Data sheet is in
  // "By Unit" mode. Same schema columns as the by-document view; only the row
  // grouping differs (one row per observation unit instead of per document).
  //
  // Refetch triggers off `dataServerVersion` (bumped only when server rows are
  // applied), not `data`, so an optimistic edit does not race its own write. A
  // short trailing debounce coalesces bursts of server updates (e.g. the
  // per-cell stream during re-extraction) into a single unit fetch instead of
  // one per changed cell.
  useEffect(() => {
    if (activeSheet !== 'data' || dataView !== 'by_unit' || !sessionId) return;
    let cancelled = false;
    const timer = window.setTimeout(() => {
      unitsAPI
        .getData(sessionId, { page: 0, pageSize: WORKSPACE_UNIT_LIMIT })
        .then((res) => {
          if (cancelled) return;
          // Same transient-empty guard as the by-document view: both views read
          // the same session data file, so a rewrite in flight blanks this one
          // too. An empty by-unit payload is only believed once the by-document
          // rows are gone as well (a real reset), since By Unit is a regrouping
          // of them. Read from the ref, not `data`, so this effect keeps keying
          // its refetch off dataServerVersion only.
          if (res.rows.length === 0 && unitDataRowCountRef.current > 0 && dataRowCountRef.current > 0) return;
          unitDataRowCountRef.current = res.rows.length;
          setUnitData(res);
        })
        .catch(() => { /* keep the rows already on screen on a transient error */ });
    }, 200);
    return () => {
      cancelled = true;
      window.clearTimeout(timer);
    };
  }, [activeSheet, dataView, sessionId, dataServerVersion]);

  // Order the By Unit rows so their unit groups appear in the same sequence as
  // the By Document view (the units' first appearance in the by-document data),
  // instead of the backend's alphabetical order. This keeps the two views
  // aligned — identical when each document maps to a single unit — while still
  // grouping each unit's rows together. Ordering only; rows are unchanged.
  const alignedUnitData = useMemo<PaginatedData>(() => {
    const rows = unitData.rows || [];
    if (rows.length === 0) return unitData;
    const unitKey = (row: DataRow) => String(row.row_name || row._unit_name || '');
    const firstSeen = new Map<string, number>();
    (data.rows || []).forEach((row, i) => {
      const k = unitKey(row);
      if (!firstSeen.has(k)) firstSeen.set(k, i);
    });
    const groups = new Map<string, DataRow[]>();
    rows.forEach((row) => {
      const k = unitKey(row);
      const g = groups.get(k);
      if (g) g.push(row);
      else groups.set(k, [row]);
    });
    const orderedKeys = Array.from(groups.keys()).sort((a, b) => {
      const ia = firstSeen.has(a) ? (firstSeen.get(a) as number) : Number.MAX_SAFE_INTEGER;
      const ib = firstSeen.has(b) ? (firstSeen.get(b) as number) : Number.MAX_SAFE_INTEGER;
      return ia !== ib ? ia - ib : a.localeCompare(b);
    });
    const orderedRows = orderedKeys.flatMap((k) => groups.get(k) as DataRow[]);
    return { ...unitData, rows: orderedRows };
  }, [unitData, data]);

  // By Document counterpart of alignedUnitData: order the by-document rows so
  // every document's rows are contiguous (preserving each document's first
  // appearance), then stable-sort within a document by unit name. This mirrors
  // the classic By Document view and lets the grid visually merge the Source
  // Document column. Ordering only; rows are unchanged.
  const alignedDocData = useMemo<PaginatedData>(() => {
    const rows = data.rows || [];
    if (rows.length === 0) return data;
    const docKey = (row: DataRow) =>
      documentDisplayName(
        row._source_document ||
          row._parent_document ||
          (Array.isArray(row.papers) ? row.papers[0] : ''),
      ).toLowerCase();
    const unitKey = (row: DataRow) => String(row.row_name || row._unit_name || '').toLowerCase();
    const firstSeen = new Map<string, number>();
    rows.forEach((row, i) => {
      const k = docKey(row);
      if (!firstSeen.has(k)) firstSeen.set(k, i);
    });
    const groups = new Map<string, DataRow[]>();
    rows.forEach((row) => {
      const k = docKey(row);
      const g = groups.get(k);
      if (g) g.push(row);
      else groups.set(k, [row]);
    });
    const orderedKeys = Array.from(groups.keys()).sort((a, b) => {
      const ia = firstSeen.has(a) ? (firstSeen.get(a) as number) : Number.MAX_SAFE_INTEGER;
      const ib = firstSeen.has(b) ? (firstSeen.get(b) as number) : Number.MAX_SAFE_INTEGER;
      return ia !== ib ? ia - ib : a.localeCompare(b);
    });
    const orderedRows = orderedKeys.flatMap((k) =>
      [...(groups.get(k) as DataRow[])].sort((x, y) => unitKey(x).localeCompare(unitKey(y))),
    );
    return { ...data, rows: orderedRows };
  }, [data]);

  useEffect(() => {
    setSheetSelection(null);
  }, [activeSheet, sessionId]);

  useEffect(() => {
    sessionModeRef.current = requestedMode;
    void refresh();
  }, [refresh, requestedMode, sessionId]);

  const estimateCurrentCost = useCallback(async () => {
    if (!sessionId || estimatingCost) return;
    if (sessionMode === 'load') {
      toast({
        title: 'No pending extraction cost',
        description: 'This imported project is already loaded. Cost estimates apply to ScheMatiQ runs.',
      });
      return;
    }
    setEstimatingCost(true);
    try {
      const estimate = await schematiqAPI.estimateCost(sessionId);
      setCostEstimate(estimate);
      setCostDialogOpen(true);
    } catch (err: any) {
      toast({
        title: 'Could not estimate cost',
        description: err?.response?.data?.detail || err?.message || 'Cost estimate request failed.',
        variant: 'destructive',
      });
    } finally {
      setEstimatingCost(false);
    }
  }, [estimatingCost, sessionId, sessionMode, toast]);

  const handleStopPipeline = useCallback(async () => {
    if (!sessionId) return;
    try {
      await schematiqAPI.stop(sessionId);
      toast({ title: 'Stopping pipeline', description: 'Saving partial progress and stopping.' });
      await refresh({ silent: true });
    } catch (err: any) {
      toast({
        title: 'Could not stop pipeline',
        description: err?.response?.data?.detail || err?.message || 'Stop request failed.',
        variant: 'destructive',
      });
    }
  }, [refresh, sessionId, toast]);

  const extractingColumns = useMemo<Set<string> | undefined>(() => {
    if (!reextraction?.columns?.length) return undefined;
    return new Set(reextraction.columns);
  }, [reextraction?.columns]);

  useEffect(() => {
    let next: CellFormatMap = {};
    try {
      localStorage.removeItem(LEGACY_CELL_FORMATS_STORAGE_KEY);
      const saved = sessionId ? localStorage.getItem(cellFormatsStorageKey(sessionId)) : null;
      const parsed = saved ? JSON.parse(saved) : null;
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) next = parsed;
    } catch {
      // Ignore malformed or unavailable local formatting.
    }
    setCellFormats(next);
    setFormatVersion((current) => current + 1);
  }, [sessionId]);

  const updateTableDisplay = useCallback((next: TableDisplayOptions) => {
    setTableDisplay(next);
    localStorage.setItem(TABLE_DISPLAY_STORAGE_KEY, JSON.stringify(next));
  }, []);

  const updateSheetSelection = useCallback((nextSelection: SheetSelection) => {
    setSheetSelection((current) => (
      selectionsEqual(current, nextSelection) ? current : nextSelection
    ));
  }, []);

  // Dedupe like updateSheetSelection: HotTable re-emits afterSelectionEnd on
  // every re-render, so returning the previous value for an unchanged excerpt
  // set is required to avoid an infinite render loop. Compares by content
  // (not array/object identity) since the excerpt objects can be freshly
  // parsed on a given render.
  const handleGroundingHighlight = useCallback((excerpts: TextExcerpt[] | null) => {
    setGroundingHighlights((current) => {
      const currentKey = JSON.stringify((current ?? []).map((e) => [e.text, e.char_start ?? null, e.char_end ?? null]));
      const nextKey = JSON.stringify((excerpts ?? []).map((e) => [e.text, e.char_start ?? null, e.char_end ?? null]));
      return currentKey === nextKey ? current : excerpts;
    });
  }, []);

  // Companion to handleGroundingHighlight: the selected cell's figure
  // citations (if any), so the source panel can show those figure images
  // alongside the source document. Same re-render-loop guard as above
  // (HotTable re-emits afterSelectionEnd on every re-render) — compares by a
  // key of figure_ids rather than array identity so an equivalent list from a
  // fresh render doesn't trigger a state update.
  const handleFigureGrounding = useCallback((figures: FigureExcerpt[] | null) => {
    setSelectedFigures((current) => {
      const currentKey = current?.map((f) => f.figure_id).join(',') ?? '';
      const nextKey = figures?.map((f) => f.figure_id).join(',') ?? '';
      return currentKey === nextKey ? current : figures;
    });
  }, []);

  const applyTableFormat = useCallback((patch: Partial<TableDisplayOptions>) => {
    const hotSelection = hotTableRef.current?.hotInstance?.getSelectedLast?.();
    const liveSelection: SheetSelection = hotSelection
      ? {
        sheet: activeSheet,
        fromRow: Math.min(hotSelection[0], hotSelection[2]),
        toRow: Math.max(hotSelection[0], hotSelection[2]),
        fromCol: Math.min(hotSelection[1], hotSelection[3]),
        toCol: Math.max(hotSelection[1], hotSelection[3]),
      }
      : null;
    const activeSelection = selectionArea(sheetSelection) > selectionArea(liveSelection)
      ? sheetSelection
      : liveSelection;

    if (!activeSelection || activeSelection.sheet !== activeSheet) {
      // No cell selection: this toggles the sheet-wide display. Snapshot both
      // sides so undo/redo restore them exactly.
      const prevDisplay = tableDisplay;
      const nextDisplay = { ...tableDisplay, ...patch };
      updateTableDisplay(nextDisplay);
      editHistory.push({
        undo: () => updateTableDisplay(prevDisplay),
        redo: () => updateTableDisplay(nextDisplay),
      });
      return;
    }

    // Compute the next formats and immer's forward/inverse patches up front (in
    // the event handler, not inside a setState updater, so there is no
    // double-run in StrictMode). The patches target only the touched keys, so
    // undo/redo in LIFO order restore exactly what this command changed.
    const keyFor = cellFormatKeyRef.current;
    if (!keyFor) return;
    const storageKey = sessionId ? cellFormatsStorageKey(sessionId) : null;
    const persist = (formats: CellFormatMap) => {
      if (!storageKey) return;
      try {
        localStorage.setItem(storageKey, JSON.stringify(formats));
      } catch {
        // localStorage unavailable (private mode / quota): formats stay in memory.
      }
    };
    const [nextFormats, forwardPatches, inversePatches] = produceWithPatches(cellFormats, (draft) => {
      for (let row = activeSelection.fromRow; row <= activeSelection.toRow; row += 1) {
        for (let col = activeSelection.fromCol; col <= activeSelection.toCol; col += 1) {
          const key = keyFor(row, col);
          if (!key) continue;
          draft[key] = { ...draft[key], ...patch };
        }
      }
    });
    setCellFormats(nextFormats);
    persist(nextFormats);
    setFormatVersion((current) => current + 1);

    const applyFormatPatches = (patches: typeof forwardPatches) => {
      setCellFormats((cur) => {
        const nextValue = applyPatches(cur, patches);
        persist(nextValue);
        return nextValue;
      });
      setFormatVersion((current) => current + 1);
    };
    editHistory.push({
      undo: () => applyFormatPatches(inversePatches),
      redo: () => applyFormatPatches(forwardPatches),
    });
  }, [activeSheet, cellFormats, editHistory, sessionId, sheetSelection, tableDisplay, updateTableDisplay]);

  const selectedDisplayOptions = useMemo(() => {
    if (!sheetSelection || sheetSelection.sheet !== activeSheet) return tableDisplay;
    const key = cellFormatKeyRef.current?.(sheetSelection.fromRow, sheetSelection.fromCol);
    const selectedFormat = key ? cellFormats[key] : undefined;
    return { ...tableDisplay, ...selectedFormat };
  }, [activeSheet, cellFormats, sheetSelection, tableDisplay]);

  // Keyboard shortcut entry point (Ctrl/Cmd+B/I/U). Toggles relative to the
  // current selection's format, exactly like the toolbar buttons, and reuses
  // applyTableFormat so cell-level vs sheet-level fallback stays identical.
  const handleFormatShortcut = useCallback(
    (key: 'bold' | 'italic' | 'underline') => {
      applyTableFormat({ [key]: !selectedDisplayOptions[key] });
    },
    [applyTableFormat, selectedDisplayOptions],
  );

  const printWorkspace = useCallback(() => {
    window.print();
  }, []);

  const exportCurrentProject = useCallback(async () => {
    if (!sessionId) return;
    const question = schema?.query || config?.query || '';
    const filename = buildExportFilename(question, 'csv', sessionId);
    try {
      const tzOffset = new Date().getTimezoneOffset();
      const path = sessionMode === 'schematiq'
        ? `/schematiq/export/${sessionId}?tz_offset=${tzOffset}`
        : `/load/export/${sessionId}?tz_offset=${tzOffset}`;
      await downloadAs(path, filename);
    } catch (err: any) {
      toast({
        title: 'Export failed',
        description: err?.response?.data?.detail || err?.message || 'Could not export this project',
        variant: 'destructive',
      });
    }
  }, [sessionId, sessionMode, schema, config, toast]);

  const saveCurrentProject = useCallback(async () => {
    if (!sessionId) return;
    const question = schema?.query || config?.query || '';
    const filename = buildExportFilename(question, 'schematiq.json', sessionId);
    try {
      const tzOffset = new Date().getTimezoneOffset();
      const path = sessionMode === 'schematiq'
        ? `/schematiq/export-complete/${sessionId}?format=json&tz_offset=${tzOffset}`
        : `/load/export-complete/${sessionId}?format=json`;
      await downloadAs(path, filename);
    } catch (err: any) {
      toast({
        title: 'Save failed',
        description: err?.response?.data?.detail || err?.message || 'Could not save this project',
        variant: 'destructive',
      });
    }
  }, [sessionId, sessionMode, schema, config, toast]);

  const saveProjectWithDocuments = useCallback(async () => {
    if (!sessionId) return;
    const question = schema?.query || config?.query || '';
    const filename = buildExportFilename(question, 'bundle.zip', sessionId);
    try {
      const tzOffset = new Date().getTimezoneOffset();
      const path = sessionMode === 'schematiq'
        ? `/schematiq/export-complete/${sessionId}?format=bundle&tz_offset=${tzOffset}`
        : `/load/export-complete/${sessionId}?format=bundle`;
      await downloadAs(path, filename);
    } catch (err: any) {
      toast({
        title: 'Save failed',
        description: err?.response?.data?.detail || err?.message || 'Could not save this project bundle',
        variant: 'destructive',
      });
    }
  }, [sessionId, sessionMode, schema, config, toast]);

  // window.find only sees painted DOM text. Handsontable virtualises rows and
  // columns, so it searched whatever happened to be in the viewport and quietly
  // reported nothing for the rest of the table -- on a 194-row sheet that is
  // most of it. The Search plugin queries the loaded dataset instead, so a hit
  // outside the viewport is found and scrolled to.
  // Handsontable's UndoRedo plugin is enabled on the grid, so the instance
  // exposes undo/redo directly. Reverted cells re-enter handleChanges with a
  // 'UndoRedo.*' source, which the persistence path does not filter out, so the
  // revert is written back rather than only shown.
  // Reached through getPlugin rather than hot.undo(): the convenience methods
  // are attached at runtime by the plugin and are not on the Handsontable type.
  // The backend 404s for a session it cannot resolve. Every fetch here swallows
  // that with .catch(() => null), so the workspace fell back to its
  // still-working state and showed "Importing…" forever, with no error anywhere
  // on screen -- the worst possible reading of "this project is gone".
  const [sessionMissing, setSessionMissing] = useState(false);
  const [shortcutsOpen, setShortcutsOpen] = useState(false);
  const [rowDensity, setRowDensityState] = useState<RowDensity>(() => {
    try {
      return parseStoredRowDensity(
        localStorage.getItem(ROW_DENSITY_STORAGE_KEY),
        localStorage.getItem(LEGACY_COMPACT_ROWS_STORAGE_KEY),
      );
    } catch {
      return 'balanced';
    }
  });

  const setRowDensity = useCallback((next: RowDensity) => {
    setRowDensityState(next);
    try {
      localStorage.setItem(ROW_DENSITY_STORAGE_KEY, next);
      localStorage.removeItem(LEGACY_COMPACT_ROWS_STORAGE_KEY);
    } catch { /* private mode */ }
  }, []);

  const cycleRowDensity = useCallback(() => {
    setRowDensityState((current) => {
      const next = nextRowDensity(current);
      try {
        localStorage.setItem(ROW_DENSITY_STORAGE_KEY, next);
        localStorage.removeItem(LEGACY_COMPACT_ROWS_STORAGE_KEY);
      } catch { /* private mode */ }
      return next;
    });
  }, []);

  // Per-project manual column widths persisted across reloads so user drag-resizes
  // override smart auto-sizing without leaking between different projects.
  const [manualColumnWidths, setManualColumnWidths] = useState<Record<string, number>>({});
  useEffect(() => {
    if (!sessionId) {
      setManualColumnWidths({});
      return;
    }
    try {
      const raw = localStorage.getItem(columnWidthsStorageKey(sessionId));
      if (!raw) {
        setManualColumnWidths({});
        return;
      }
      const parsed = JSON.parse(raw);
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        const clean: Record<string, number> = {};
        for (const [k, v] of Object.entries(parsed)) {
          if (typeof v === 'number' && Number.isFinite(v) && v >= 50 && v <= 1200) {
            clean[k] = Math.round(v);
          }
        }
        setManualColumnWidths(clean);
      } else {
        setManualColumnWidths({});
      }
    } catch {
      setManualColumnWidths({});
    }
  }, [sessionId]);

  const handleColumnResize = useCallback((columnKey: string, width: number) => {
    const rounded = Math.round(width);
    if (!Number.isFinite(rounded) || rounded < 50 || rounded > 1200) return;
    setManualColumnWidths((prev) => {
      if (prev[columnKey] === rounded) return prev;
      const next = { ...prev, [columnKey]: rounded };
      if (sessionId) {
        try {
          localStorage.setItem(columnWidthsStorageKey(sessionId), JSON.stringify(next));
        } catch { /* private mode */ }
      }
      return next;
    });
  }, [sessionId]);

  const resetColumnWidths = useCallback(() => {
    setManualColumnWidths({});
    if (sessionId) {
      try {
        localStorage.removeItem(columnWidthsStorageKey(sessionId));
      } catch { /* private mode */ }
    }
  }, [sessionId]);

  // Must be the same stack the Ctrl/Cmd+Z shortcuts drive. These used to call
  // Handsontable's UndoRedo plugin, which is now disabled (undo={false} on the
  // grid) in favour of the workspace edit-history stack -- so the menu items
  // were calling a plugin that no longer runs and silently did nothing, while
  // the keyboard path worked.
  const undoEdit = useCallback(() => { editHistory.undo(); }, [editHistory]);
  const redoEdit = useCallback(() => { editHistory.redo(); }, [editHistory]);

  const runInlineSearch = useCallback((term: string) => {
    setInlineSearchQuery(term);
    const hot = hotTableRef.current?.hotInstance;
    const searchApi = sheetSearchApiRef.current;
    if (!hot || !searchApi) {
      setInlineSearchMatches([]);
      setInlineSearchIndex(0);
      return;
    }
    const trimmed = term.trim();
    if (!trimmed) {
      searchApi.find('');
      setInlineSearchMatches([]);
      setInlineSearchIndex(0);
      return;
    }
    const results = searchApi.find(trimmed);
    setInlineSearchMatches(results);
    setInlineSearchIndex(0);
    if (results.length > 0) {
      hot.selectCell(results[0].row, results[0].col);
    }
  }, []);

  const stepInlineSearch = useCallback((delta: 1 | -1) => {
    if (inlineSearchMatches.length === 0) return;
    const nextIdx = (inlineSearchIndex + delta + inlineSearchMatches.length) % inlineSearchMatches.length;
    setInlineSearchIndex(nextIdx);
    const target = inlineSearchMatches[nextIdx];
    hotTableRef.current?.hotInstance?.selectCell(target.row, target.col);
  }, [inlineSearchIndex, inlineSearchMatches]);

  const closeInlineSearch = useCallback(() => {
    setInlineSearchOpen(false);
    setInlineSearchQuery('');
    setInlineSearchMatches([]);
    setInlineSearchIndex(0);
    sheetSearchApiRef.current?.find('');
  }, []);

  useEffect(() => {
    // Switching sheets invalidates active inline search highlights.
    if (inlineSearchOpen) closeInlineSearch();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [activeSheet]);

  const searchPage = useCallback(() => {
    setInlineSearchOpen(true);
  }, []);

  // Global Cmd/Ctrl+K (Command Palette) and Cmd/Ctrl+F (Inline Sheet Find).
  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      if (!(event.metaKey || event.ctrlKey) || event.altKey) return;
      const key = event.key.toLowerCase();
      if (key === 'k') {
        event.preventDefault();
        setCommandPaletteOpen((open) => !open);
        return;
      }
      if (key === 'f' && sessionId && (activeSheet === 'data' || activeSheet === 'schema' || activeSheet === 'unit')) {
        const target = event.target as HTMLElement | null;
        // Let the user use native/document search if focused inside the source document panel.
        if (target?.closest('.workspace-source-panel')) return;
        // Keep the browser's own find while typing in a text field (chat composer,
        // dialogs). Handsontable keeps focus on its own hidden textarea even when
        // not editing, so text fields inside the grid still open sheet search.
        const isTextField =
          target?.tagName === 'INPUT' ||
          target?.tagName === 'TEXTAREA' ||
          target?.tagName === 'SELECT' ||
          Boolean(target?.isContentEditable);
        if (isTextField && !target?.closest('.handsontable')) return;
        event.preventDefault();
        setInlineSearchOpen(true);
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [activeSheet, sessionId]);

  const importExistingProject = useCallback(async (file: File) => {
    setImportingProject(true);
    try {
      const upload = await loadAPI.uploadFile(file);
      await loadAPI.parseFile(upload.session_id);
      updateSessionMode('load');
      setActiveSheet('data');
      toast({
        title: 'Project imported',
        description: `${file.name} is open in the workspace.`,
      });
      navigate(`/workspace/${upload.session_id}?mode=load`, { replace: true });
    } catch (err: any) {
      toast({
        title: 'Import failed',
        description: err?.response?.data?.detail || err?.message || 'Could not import this project file',
        variant: 'destructive',
      });
    } finally {
      setImportingProject(false);
      if (importInputRef.current) importInputRef.current.value = '';
    }
  }, [navigate, toast, updateSessionMode]);

  const progressPercent = Math.round((status?.progress || 0) * 100);
  const topbarQuestion = schema?.query || config?.query || '';
  const projectTitle = topbarQuestion || (sessionId ? `ScheMatiQ ${sessionId.slice(0, 8)}` : 'Untitled workspace');
  // Extraction has stopped moving, either successfully or not. Used to decide
  // whether an empty data payload means "nothing yet" or "nothing left".
  const extractionSettled = useMemo(() => {
    const rawStatus = status?.status || '';
    return ['completed', 'schema_extracted', 'stopped', 'error', 'failed'].includes(rawStatus);
  }, [status?.status]);

  const allExtractableColumns = useMemo(
    () =>
      (schema?.schema ?? [])
        .map((col) => col.name)
        .filter((name): name is string => Boolean(name) && !name.toLowerCase().endsWith('_excerpt')),
    [schema?.schema],
  );
  // The grid loads one page (WORKSPACE_ROW_LIMIT rows / WORKSPACE_UNIT_LIMIT
  // units). When the project has more, say so instead of silently showing a
  // partial table.
  const rowLimit = useMemo(() => {
    if (dataView === 'by_unit') {
      if (!unitData.has_more) return null;
      return { shown: unitData.rows.length, total: unitData.total_count, unit: 'units' as const };
    }
    if (!data.has_more) return null;
    return { shown: data.rows.length, total: data.total_count, unit: 'rows' as const };
  }, [data.has_more, data.rows.length, data.total_count, dataView, unitData.has_more, unitData.rows.length, unitData.total_count]);

  const isDataMissing =
    Boolean(sessionId) &&
    !sessionMissing &&
    Boolean(data?.data_missing) &&
    extractionSettled &&
    !reextraction;

  const chromeStatus = useMemo(
    () =>
      formatWorkspaceChromeStatus({
        sessionId,
        loading,
        sessionMissing,
        status,
        sessionMode,
        rowCount: data.total_count,
        schema,
      }),
    [sessionId, loading, sessionMissing, status, sessionMode, data.total_count, schema],
  );
  const isHomeScreen = !sessionId && !sessionMissing;
  // Below the stacked breakpoint the panes sit one above the other and the
  // divider is display:none, so a chat width measured in pixels no longer says
  // anything about whether a pane is collapsed. Left live, the default 380px
  // chat satisfied `chatWidth >= innerWidth - 80` on any viewport under 460px,
  // which hid the sheet and -- with the divider removed from the grid flow --
  // dropped the chat into the 8px divider track, rendering an empty workspace.
  const isSheetHidden = !isHomeScreen && !isStacked && chatWidth >= viewportWidth - 80;
  const isChatHidden = isHomeScreen || isChatCollapsed || (!isStacked && chatWidth <= 24);
  // Undefined while stacked so the inline style does not outrank the
  // `max-width: 900px` rule in Workspace.css, which is what silently defeated
  // the responsive layout before.
  const bodyGridColumns = isHomeScreen
    ? 'minmax(0, 1fr)'
    : isStacked
      ? undefined
      : isSheetHidden
        ? '0px 8px minmax(0, 1fr)'
        : isChatHidden
          ? 'minmax(0, 1fr) 8px 0px'
          : `minmax(0, 1fr) 8px ${chatWidth}px`;
  // The stacked layout's bottom row is otherwise a fixed 340px from
  // Workspace.css. Only override it (same axis the media query controls) to
  // collapse the row when chat is explicitly closed -- there's no drag
  // gesture while stacked, so this is the only way to reclaim that space.
  // Keyed off isChatCollapsed rather than isChatHidden: the chatWidth-derived
  // half of isChatHidden is meaningless while stacked and, by construction,
  // always false here -- except for one stale render right as the viewport
  // crosses the breakpoint, where reading it would collapse the row for a
  // frame with nothing to bring it back (no CSS fallback exists on this axis).
  const bodyGridRows = isStacked
    ? (isHomeScreen || isChatCollapsed ? 'minmax(0, 1fr) 0px' : 'minmax(0, 1fr) 340px')
    : undefined;
  // Reopening has to cover both ways chat gets hidden: an explicit close
  // (isChatCollapsed) and dragging the divider shut in split view, which
  // snaps chatWidth to 0 and leaves isChatCollapsed untouched. Clearing only
  // the former would make the reopen button a no-op after a full drag-close.
  const openChat = useCallback(() => {
    setIsChatCollapsed(false);
    if (chatWidth <= 24) setChatWidth(380);
  }, [chatWidth, setChatWidth, setIsChatCollapsed]);
  // Symmetric guard for the other direction: closing while chat is full-screen
  // (chatWidth pinned at viewportWidth, so isSheetHidden is also true) would
  // otherwise leave both panes hidden at once -- a blank workspace body with
  // nothing but the floating reopen button on it.
  const closeChat = useCallback(() => {
    setIsChatCollapsed(true);
    if (isSheetHidden) setChatWidth(380);
  }, [isSheetHidden, setChatWidth, setIsChatCollapsed]);
  const splitView = useCallback(() => {
    setIsChatCollapsed(false);
    setChatWidth(380);
  }, [setChatWidth, setIsChatCollapsed]);
  // Crossing the breakpoint resizes the grid without changing chatWidth, so the
  // revision has to carry it too or Handsontable keeps stale measurements.
  const gridLayoutRevision = `${chatWidth}:${isStacked ? 'stacked' : 'split'}:${rowDensity}`;
  const reextractionPercent = Math.round((reextraction?.progress || 0) * 100);
  const bottombarStatus = reextraction
    ? `Re-extracting ${reextraction.columns.join(', ')} (${reextraction.processedDocuments}/${reextraction.totalDocuments || '?'} docs)`
    : (status?.current_step || status?.status || 'No project status');
  const bottombarProgress = reextraction ? reextractionPercent : progressPercent;

  // Source document of the currently selected data row, used by the optional
  // source panel on the Data sheet. Uses the raw _source_document value so it
  // matches the document names the content endpoint allowlists.
  const selectedSourceDoc = useMemo<string | null>(() => {
    if (activeSheet !== 'data' || !sheetSelection || sheetSelection.sheet !== 'data') return null;
    const rows = (dataView === 'by_unit' ? alignedUnitData : alignedDocData).rows || [];
    if (rows.length === 0) return null;
    const visualRow = sheetSelection.fromRow;
    if (visualRow == null || visualRow < 0) return null;

    // Map the visually selected row to its data row, accounting for column
    // sorting. toPhysicalRow can return null/-1 for out-of-range rows, so guard
    // and fall back to the visual index, then bound-check before reading.
    const hot = hotTableRef.current?.hotInstance;
    let physical = visualRow;
    if (hot && typeof hot.toPhysicalRow === 'function') {
      const mapped = hot.toPhysicalRow(visualRow);
      if (mapped != null && mapped >= 0) physical = mapped;
    }
    const row = rows[physical] ?? rows[visualRow];
    if (!row) return null;

    const raw =
      row._source_document ||
      row._parent_document ||
      (Array.isArray(row.papers) ? row.papers[0] : undefined);
    return raw ? String(raw).trim() : null;
  }, [activeSheet, sheetSelection, alignedDocData, alignedUnitData, dataView]);

  const handleAttachSourceDocs = useCallback(
    async (e: ChangeEvent<HTMLInputElement>) => {
      const files = Array.from(e.target.files || []);
      e.target.value = '';
      if (!sessionId || files.length === 0) return;
      setAttachingSourceDocs(true);
      try {
        const res = await unitsAPI.attachSourceDocuments(sessionId, files);
        setSourceDocReloadToken((t) => t + 1);
        // Some files can be attached while others are skipped (e.g. over the
        // size limit). The backend still returns 200 in that case, so without
        // this the user is never told those specific previews won't resolve.
        const skipped = res.skipped ?? [];
        if (skipped.length > 0) {
          toast({
            title: `${skipped.length} file${skipped.length === 1 ? '' : 's'} skipped`,
            description: `${describeSkippedAttachments(skipped)}. The other files were attached.`,
            variant: 'destructive',
          });
        }
      } catch (err) {
        toast({
          title: 'Upload failed',
          description: 'Could not attach the source documents. Please try again.',
          variant: 'destructive',
        });
      } finally {
        setAttachingSourceDocs(false);
      }
    },
    [sessionId, toast],
  );

  // Documents that produced no observation unit during extraction. Same source
  // the classic flow reads, so it is populated for both live and loaded sessions.
  const skippedDocuments = session?.statistics?.skipped_documents ?? [];
  const skippedTotalDocuments =
    (session?.statistics?.total_documents ?? session?.statistics?.total_rows ?? 0) + skippedDocuments.length;

  // Stable callbacks for SpreadsheetSurface. It is wrapped in React.memo, so an
  // inline arrow here would give it new props on every Workspace render (chat,
  // socket progress) and silently defeat the memo.
  const openSourcePanel = useCallback(() => setShowSourcePanel(true), []);
  const requestGroundingScroll = useCallback(() => setGroundingScrollNonce((n) => n + 1), []);
  const refreshSurfaceSilently = useCallback(() => refresh({ silent: true }), [refresh]);
  const openNewProjectDialog = useCallback(() => setProjectDialogOpen(true), []);
  const openImportPicker = useCallback(() => importInputRef.current?.click(), []);

  // Active rows & non-excerpt schema columns used for health metrics,
  // command palette, and column inspector.
  const activeDataSet = useMemo(
    () => (dataView === 'by_unit' ? alignedUnitData : alignedDocData),
    [alignedDocData, alignedUnitData, dataView],
  );
  const nonExcerptSchemaCols = useMemo<ColumnInfo[]>(
    () =>
      ((schema?.schema ?? []) as ColumnInfo[]).filter(
        (c) => !c.name.toLowerCase().endsWith('_excerpt'),
      ),
    [schema?.schema],
  );

  // Visual value-grouping colors per column. Category columns default to
  // colored once per session; users can toggle any column (or all/none) via
  // the toolbar paintbrush popover.
  const [coloredColumns, setColoredColumns] = useState<Set<string>>(() => new Set());
  const colorInitSessionRef = useRef<string | null>(null);
  useEffect(() => {
    colorInitSessionRef.current = null;
    setColoredColumns(new Set());
  }, [sessionId]);

  useEffect(() => {
    if (!sessionId || nonExcerptSchemaCols.length === 0) return;
    if (colorInitSessionRef.current === sessionId) return;
    colorInitSessionRef.current = sessionId;
    const defaultCategoryCols = nonExcerptSchemaCols
      .filter(
        (col) =>
          col.value_kind === 'category' ||
          (Array.isArray(col.allowed_values) && col.allowed_values.length > 1),
      )
      .map((col) => col.name);
    setColoredColumns(new Set(defaultCategoryCols));
  }, [sessionId, nonExcerptSchemaCols]);

  const colorColumns = useMemo(
    () =>
      nonExcerptSchemaCols.map((col) => ({
        name: col.name,
        label: col.display_name || col.name,
      })),
    [nonExcerptSchemaCols],
  );

  const toggleColoredColumn = useCallback((columnName: string) => {
    setColoredColumns((prev) => {
      const next = new Set(prev);
      if (next.has(columnName)) next.delete(columnName);
      else next.add(columnName);
      return next;
    });
  }, []);

  const setAllColoredColumns = useCallback(
    (colorAll: boolean) => {
      setColoredColumns(colorAll ? new Set(colorColumns.map((c) => c.name)) : new Set());
    },
    [colorColumns],
  );

  // Table health scan: ungrounded, off-list and confirmed-empty cells. Stores the
  // row index into activeDataSet (the rows the grid renders) and the column NAME;
  // the grid column is resolved at jump time with propToCol, so the result does
  // not depend on how many provenance or hidden columns precede schema columns.
  type HealthCell = { row: number; colName: string };
  const tableHealth = useMemo(() => {
    const ungrounded: HealthCell[] = [];
    const offlist: HealthCell[] = [];
    const confirmedEmpty: HealthCell[] = [];
    const rows = activeDataSet.rows || [];
    if (rows.length === 0 || nonExcerptSchemaCols.length === 0) {
      return { ungrounded, offlist, confirmedEmpty };
    }
    const allowedByCol = new Map<string, Set<string>>();
    nonExcerptSchemaCols.forEach((col) => {
      const keys = categoryAllowedKeys(col);
      if (keys) allowedByCol.set(col.name, keys);
    });
    rows.forEach((row, rIdx) => {
      const rowData = row.data || {};
      nonExcerptSchemaCols.forEach((col) => {
        const cell = { row: rIdx, colName: col.name };
        const raw = rowData[col.name];
        if (raw && typeof raw === 'object') {
          if ((raw as { _ungrounded?: boolean })._ungrounded) ungrounded.push(cell);
          if ((raw as { _confirmed_empty?: boolean })._confirmed_empty) confirmedEmpty.push(cell);
        }
        const allowed = allowedByCol.get(col.name);
        if (allowed && isOffListValue(raw, allowed)) offlist.push(cell);
      });
    });
    return { ungrounded, offlist, confirmedEmpty };
  }, [activeDataSet.rows, nonExcerptSchemaCols]);

  const jumpToHealthCell = useCallback((kind: 'ungrounded' | 'offlist' | 'confirmedEmpty') => {
    const list = tableHealth[kind];
    if (list.length === 0) return;
    const prev = healthJumpCursorRef.current[kind] ?? -1;
    const nextIdx = (prev + 1) % list.length;
    healthJumpCursorRef.current[kind] = nextIdx;
    const target = list[nextIdx];
    setActiveSheet('data');
    if (kind === 'ungrounded' || kind === 'offlist') setShowSourcePanel(true);
    window.requestAnimationFrame(() => {
      const hot = hotTableRef.current?.hotInstance;
      if (!hot) return;
      const col = hot.propToCol(target.colName);
      if (typeof col !== 'number' || col < 0) return;
      const visualRow = hot.toVisualRow(target.row);
      const r = visualRow != null && visualRow >= 0 ? visualRow : target.row;
      hot.selectCell(r, col);
      hot.scrollViewportTo(r, col);
    });
  }, [tableHealth]);

  const handleOpenColumnInspector = useCallback((columnName: string) => {
    setColumnInspector({ open: true, mode: 'edit', columnName });
  }, []);

  const handleAddColumnAction = useCallback(() => {
    setColumnInspector({ open: true, mode: 'create', columnName: null });
  }, []);

  const inspectedColumnObj = useMemo(
    () => (columnInspector.columnName ? nonExcerptSchemaCols.find((c) => c.name === columnInspector.columnName) ?? null : null),
    [columnInspector.columnName, nonExcerptSchemaCols],
  );

  const dataGridNode = (
    <div className="workspace-grid-wrap">
      <InlineSearchBar
        open={inlineSearchOpen}
        query={inlineSearchQuery}
        matches={inlineSearchMatches}
        activeIndex={inlineSearchIndex}
        onQueryChange={runInlineSearch}
        onNext={() => stepInlineSearch(1)}
        onPrev={() => stepInlineSearch(-1)}
        onClose={closeInlineSearch}
      />
      <SpreadsheetSurface
        activeSheet={activeSheet}
        data={activeSheet === 'data' && dataView === 'by_unit' ? alignedUnitData : alignedDocData}
        schema={schema}
        displayOptions={tableDisplay}
        cellFormats={cellFormats}
        formatVersion={formatVersion}
        hotTableRef={hotTableRef}
        deleteColumnsRef={deleteColumnsRef}
        searchTermRef={activeSearchTermRef}
        searchApiRef={sheetSearchApiRef}
        onSelectionChange={updateSheetSelection}
        onGroundingHighlight={handleGroundingHighlight}
        onFigureGrounding={handleFigureGrounding}
        onRequestSourcePanel={openSourcePanel}
        onGroundingScrollRequest={requestGroundingScroll}
        onRefresh={refreshSurfaceSilently}
        onSchemaRefresh={refreshSchemaOnly}
        onRefreshData={refreshAfterEdit}
        onOptimisticCellEdit={applyOptimisticCellEdits}
        onEditFollowUp={notifyEditFollowUp}
        onEditEnd={flushDeferredData}
        onToggleFormatShortcut={handleFormatShortcut}
        onUndo={undoEdit}
        onRedo={redoEdit}
        onRecordEdit={editHistory.push}
        onFillEmptyCells={fillEmptyCells}
        onRetryWrongCells={retryWrongCells}
        applyCellUpdatesRef={applyCellUpdatesRef}
        cellFormatKeyRef={cellFormatKeyRef}
        onNewProject={openNewProjectDialog}
        onImportProject={openImportPicker}
        sessionMissing={sessionMissing}
        rowDensity={rowDensity}
        manualColumnWidths={manualColumnWidths}
        onColumnResize={handleColumnResize}
        flatSortMode={flatSortMode}
        coloredColumns={coloredColumns}
        onInspectColumn={handleOpenColumnInspector}
        extractingColumns={extractingColumns}
        layoutRevision={gridLayoutRevision}
        dataView={dataView}
      />
      {/*
        Show the blocking overlay while a project is loading or importing.
        `loading` only makes sense once a session exists (we're fetching its
        data), but an import happens BEFORE the route has a session id — so it
        must not be gated on `sessionId`, otherwise the slow upload+parse shows
        no feedback at all until navigation completes.
      */}
      {(importingProject || (loading && sessionId)) && (
        <div className="workspace-loading-overlay" role="status" aria-live="polite">
          <div className="workspace-loading-card">
            <Loader2 className="h-5 w-5 animate-spin" />
            <span>{importingProject ? 'Importing project…' : 'Loading project…'}</span>
          </div>
        </div>
      )}
      {/*
        Structure is on screen (overlay cleared) but the row payload is still
        streaming in. Show a small non-blocking badge instead of covering the
        whole grid, so the project reads as "open, loading rows" rather than
        "stuck". Suppressed while the full overlay or an import is showing.
      */}
      {dataLoading && !loading && !importingProject && sessionId && (
        <div className="workspace-data-loading-badge" role="status" aria-live="polite">
          <Loader2 className="h-3.5 w-3.5 animate-spin" />
          <span>Loading rows…</span>
        </div>
      )}
    </div>
  );

  const jumpToColumn = useCallback((columnName: string) => {
    setActiveSheet('data');
    window.requestAnimationFrame(() => {
      const hot = hotTableRef.current?.hotInstance;
      if (!hot) return;
      // Schema columns are keyed by name in the grid, so this resolves the exact
      // visual column regardless of provenance, legacy _excerpt or moved columns.
      const col = hot.propToCol(columnName);
      if (typeof col !== 'number' || col < 0) return;
      if (hot.countRows() > 0) {
        hot.selectCell(0, col);
        hot.scrollViewportTo(0, col);
      }
    });
  }, []);

  const jumpToDocument = useCallback((docName: string) => {
    setActiveSheet('data');
    setShowSourcePanel(true);
    window.requestAnimationFrame(() => {
      const hot = hotTableRef.current?.hotInstance;
      if (!hot) return;
      // Search the rows the grid actually renders (the aligned/grouped set), then
      // map to the visual row so a sorted grid lands on the right line.
      const rowIdx = (activeDataSet.rows || []).findIndex((r) => {
        const raw = r._source_document || r._parent_document || (Array.isArray(r.papers) ? r.papers[0] : '');
        return raw === docName || documentDisplayName(raw) === documentDisplayName(docName);
      });
      if (rowIdx < 0) return;
      const visualRow = hot.toVisualRow(rowIdx);
      const r = visualRow != null && visualRow >= 0 ? visualRow : rowIdx;
      hot.selectCell(r, 0);
      hot.scrollViewportTo(r, 0);
    });
  }, [activeDataSet.rows]);

  const commandPaletteItems = useMemo<CommandPaletteItem[]>(() => {
    const hasProject = Boolean(sessionId);
    const items: CommandPaletteItem[] = [
      {
        id: 'act-new',
        label: 'New project',
        subtitle: 'Create a new extraction project from documents',
        group: 'Actions',
        icon: <Plus className="h-4 w-4" />,
        onSelect: openNewProjectDialog,
      },
      {
        id: 'act-import',
        label: 'Import project file',
        subtitle: 'Open .schematiq.json, .zip bundle, or CSV',
        group: 'Actions',
        icon: <FileUp className="h-4 w-4" />,
        onSelect: openImportPicker,
      },
      {
        id: 'act-find',
        label: 'Find in sheet',
        group: 'Actions',
        shortcut: '⌘F',
        icon: <Search className="h-4 w-4" />,
        disabled: !hasProject,
        onSelect: searchPage,
      },
      {
        id: 'act-source',
        label: showSourcePanel ? 'Hide source document panel' : 'Show source document panel',
        group: 'Actions',
        icon: <PanelLeft className="h-4 w-4" />,
        disabled: !hasProject,
        onSelect: () => {
          setActiveSheet('data');
          setShowSourcePanel((v) => !v);
        },
      },
      {
        id: 'act-row-density',
        label: `Cycle row height (current: ${rowDensity === 'compact' ? 'Compact' : rowDensity === 'expanded' ? 'Expanded' : 'Balanced'})`,
        group: 'Actions',
        icon: <Rows3 className="h-4 w-4" />,
        disabled: !hasProject,
        onSelect: cycleRowDensity,
      },
      {
        id: 'act-sort-mode',
        label: flatSortMode ? 'Group rows by document / unit' : 'Unmerge rows to enable column sorting',
        group: 'Actions',
        icon: <ArrowUpDown className="h-4 w-4" />,
        disabled: !hasProject,
        onSelect: () => {
          setActiveSheet('data');
          setFlatSortMode((v) => !v);
        },
      },
      {
        id: 'act-chat',
        label: isChatHidden ? 'Open AI Assistant chat' : 'Reset split view (Table + Chat)',
        group: 'Actions',
        icon: <Bot className="h-4 w-4" />,
        disabled: !hasProject,
        onSelect: isChatHidden ? openChat : splitView,
      },
      {
        id: 'act-add-col',
        label: 'Add new column',
        subtitle: 'Open column inspector to define a new schema field',
        group: 'Actions',
        icon: <Plus className="h-4 w-4" />,
        disabled: !hasProject,
        onSelect: handleAddColumnAction,
      },
      {
        id: 'act-add-docs',
        label: 'Add more documents',
        group: 'Actions',
        icon: <FolderPlus className="h-4 w-4" />,
        disabled: !hasProject,
        onSelect: () => setActiveSheet('documents'),
      },
      {
        id: 'act-reextract',
        label: 'Re-extract table',
        group: 'Actions',
        icon: <RotateCw className="h-4 w-4" />,
        disabled: !hasProject || !pendingRerunKind || rerunStarting,
        onSelect: runPendingEdits,
      },
      {
        id: 'act-estimate',
        label: 'Estimate project cost',
        group: 'Actions',
        icon: <Sparkles className="h-4 w-4" />,
        disabled: !hasProject,
        onSelect: estimateCurrentCost,
      },
      {
        id: 'act-undo',
        label: 'Undo last edit',
        group: 'Actions',
        shortcut: '⌘Z',
        icon: <Undo2 className="h-4 w-4" />,
        disabled: !hasProject,
        onSelect: undoEdit,
      },
      {
        id: 'act-redo',
        label: 'Redo edit',
        group: 'Actions',
        shortcut: '⇧⌘Z',
        icon: <Redo2 className="h-4 w-4" />,
        disabled: !hasProject,
        onSelect: redoEdit,
      },
      {
        id: 'act-csv',
        label: 'Download table (.csv)',
        group: 'Actions',
        icon: <Download className="h-4 w-4" />,
        disabled: !hasProject,
        onSelect: exportCurrentProject,
      },
      {
        id: 'act-save-bundle',
        label: 'Save project with documents (.zip)',
        group: 'Actions',
        icon: <Save className="h-4 w-4" />,
        disabled: !hasProject,
        onSelect: saveProjectWithDocuments,
      },
      {
        id: 'act-shortcuts',
        label: 'Keyboard shortcuts',
        group: 'Actions',
        icon: <Keyboard className="h-4 w-4" />,
        onSelect: () => setShortcutsOpen(true),
      },
    ];

    SHEETS.forEach((sheet) => {
      items.push({
        id: `sheet-${sheet.id}`,
        label: `Go to ${sheet.label}`,
        group: 'Sheets',
        icon: <Table2 className="h-4 w-4" />,
        onSelect: () => setActiveSheet(sheet.id),
      });
    });

    nonExcerptSchemaCols.forEach((col) => {
      items.push({
        id: `col-${col.name}`,
        label: col.display_name || col.name,
        subtitle: col.definition,
        group: 'Columns',
        keywords: `${col.name} ${col.value_kind ?? ''}`,
        icon: <Columns3 className="h-4 w-4" />,
        disabled: !hasProject,
        onSelect: () => jumpToColumn(col.name),
      });
    });

    (documents?.documents ?? []).forEach((doc) => {
      items.push({
        id: `doc-${doc.name}`,
        label: documentDisplayName(doc.name),
        subtitle: `${doc.rowCount} row${doc.rowCount === 1 ? '' : 's'}`,
        group: 'Documents',
        icon: <FileText className="h-4 w-4" />,
        disabled: !hasProject,
        onSelect: () => jumpToDocument(doc.name),
      });
    });

    return items;
  }, [
    rowDensity,
    documents?.documents,
    estimateCurrentCost,
    exportCurrentProject,
    flatSortMode,
    handleAddColumnAction,
    isChatHidden,
    jumpToColumn,
    jumpToDocument,
    nonExcerptSchemaCols,
    openChat,
    openImportPicker,
    openNewProjectDialog,
    pendingRerunKind,
    redoEdit,
    rerunStarting,
    runPendingEdits,
    saveProjectWithDocuments,
    searchPage,
    sessionId,
    showSourcePanel,
    splitView,
    cycleRowDensity,
    undoEdit,
  ]);

  return (
    <div className="workspace-root h-full w-full" data-semantic-grid="true">
      <SpreadsheetChrome
        projectTitle={projectTitle}
        sessionStatus={chromeStatus}
        canUseProjectActions={Boolean(sessionId)}
        displayOptions={selectedDisplayOptions}
        onNewProject={openNewProjectDialog}
        onImportProject={openImportPicker}
        onOpenSession={(id, mode) => {
          const suffix = mode === 'load' ? '?mode=load' : '';
          navigate(`/workspace/${id}${suffix}`, { replace: true });
        }}
        onOpenClassic={() => {
          if (sessionId) navigate(`/visualize/${sessionId}?mode=${sessionMode}`);
        }}
        onProjectDetails={() => setDetailsDialogOpen(true)}
        onRefresh={refresh}
        onPrint={printWorkspace}
        onExport={exportCurrentProject}
        onSaveProject={saveCurrentProject}
        onSaveProjectWithDocs={saveProjectWithDocuments}
        onHome={() => navigate('/workspace')}
        onSearch={searchPage}
        onOpenCommandPalette={() => setCommandPaletteOpen(true)}
        onCycleRowDensity={cycleRowDensity}
        onSelectRowDensity={setRowDensity}
        onResetColumnWidths={resetColumnWidths}
        hasCustomColumnWidths={Object.keys(manualColumnWidths).length > 0}
        onKeyboardShortcuts={() => setShortcutsOpen(true)}
        onUndo={undoEdit}
        onRedo={redoEdit}
        onEstimateCost={estimateCurrentCost}
        onOpenChat={openChat}
        onSplitView={splitView}
        onRunPendingEdits={runPendingEdits}
        onAddDocuments={() => setActiveSheet('documents')}
        onAddColumn={handleAddColumnAction}
        onApplyFormat={applyTableFormat}
        onReportIssue={() => setReportOpen(true)}
        onCite={() => setCiteOpen(true)}
        rerunDisabled={!sessionId || !pendingRerunKind || rerunStarting}
        rowDensity={rowDensity}
        canUndo={historyCounts.undo > 0}
        canRedo={historyCounts.redo > 0}
        colorColumns={colorColumns}
        coloredColumns={coloredColumns}
        onToggleColoredColumn={toggleColoredColumn}
        onSetAllColoredColumns={setAllColoredColumns}
        estimatingCost={estimatingCost}
        minimalChrome={isHomeScreen}
      />

      {sessionId && (
        <PipelineStepper
          status={status}
          reextraction={reextraction}
          stoppingReextraction={stoppingReextraction}
          onStopReextraction={stopReextraction}
          onStopPipeline={canRunPipeline ? () => void handleStopPipeline() : undefined}
          onOpenMonitor={() => setActiveSheet('monitor')}
        />
      )}

      {obsUnitReviewAlert && sessionId && activeSheet !== 'monitor' && (
        <div className="workspace-followup-banner workspace-obs-review-banner" role="status">
          <div className="workspace-followup-banner-copy">
            <strong>Observation unit ready for review</strong>
            <span>
              The pipeline paused so you can confirm or edit the discovered observation unit before schema discovery continues.
            </span>
          </div>
          <div className="workspace-followup-banner-actions">
            <button
              className="workspace-followup-action workspace-followup-action-primary"
              type="button"
              onClick={() => setActiveSheet('monitor')}
            >
              <Layers className="h-3.5 w-3.5" />
              Review &amp; Continue
            </button>
          </div>
        </div>
      )}

      {pendingRerunKind && (
        <PendingRerunBanner
          kind={pendingRerunKind}
          columns={pendingSchemaColumns}
          canRediscoverSchema={canRediscoverSchema}
          busy={rerunStarting}
          onReextract={() => requestReextraction(pendingRerunKind === 'schema' ? pendingSchemaColumns : undefined)}
          onRediscover={startSchemaRediscovery}
          onDismiss={clearPendingRerun}
        />
      )}

      {dataLoadError && sessionId && (
        <DataLoadErrorBanner
          message={dataLoadError}
          retrying={dataRetrying}
          onRetry={() => void retryDataLoad()}
        />
      )}

      <div
        className="workspace-body"
        data-dragging={isDraggingDivider}
        style={{ gridTemplateColumns: bodyGridColumns, gridTemplateRows: bodyGridRows }}
      >
        <section className="workspace-sheet-pane" data-hidden={isSheetHidden}>
          {isHomeScreen ? (
            <StartHub
              // No refresh() here: sessionId is still undefined in this render,
              // so it would no-op. The navigate to /workspace/:id loads the project.
              onCreated={() => setActiveSheet('data')}
            />
          ) : (
          <>
          {activeSheet === 'data' && (
            <div className="workspace-data-toolbar">
              <ViewModeToggle
                viewMode={dataView === 'by_unit' ? 'by_unit' : 'standard'}
                onViewModeChange={(mode) => setDataView(mode === 'by_unit' ? 'by_unit' : 'by_document')}
              />
              <span className="workspace-data-toolbar-sep" />
              <Button
                size="sm"
                variant={flatSortMode ? 'secondary' : 'outline'}
                onClick={() => setFlatSortMode((v) => !v)}
                className="gap-1.5"
                aria-pressed={flatSortMode}
                title={
                  flatSortMode
                    ? 'Flat rows active (all columns sortable). Click to restore merged group spans.'
                    : 'Unmerge grouped rows so you can sort by any column'
                }
              >
                <ArrowUpDown className="h-3.5 w-3.5" />
                {flatSortMode ? 'Flat (sortable)' : 'Sort rows'}
              </Button>
              <span className="workspace-data-toolbar-sep" />
              <Button
                size="sm"
                variant={showSourcePanel ? 'secondary' : 'outline'}
                onClick={() => setShowSourcePanel((v) => !v)}
                className="gap-1.5"
                aria-pressed={showSourcePanel}
                title="Show the source document for the selected row, side by side with the data"
              >
                <PanelLeft className="h-4 w-4" />
                {showSourcePanel ? 'Hide source' : 'Show source document'}
              </Button>
              <span style={{ flex: 1 }} />
              {sessionId && (
                <div className="workspace-health-pills">
                  {tableHealth.ungrounded.length > 0 && (
                    <button
                      type="button"
                      className="workspace-health-pill is-ungrounded"
                      onClick={() => jumpToHealthCell('ungrounded')}
                      title="Jump to next ungrounded cell (no supporting quote)"
                    >
                      ? Ungrounded ({tableHealth.ungrounded.length})
                    </button>
                  )}
                  {tableHealth.offlist.length > 0 && (
                    <button
                      type="button"
                      className="workspace-health-pill is-offlist"
                      onClick={() => jumpToHealthCell('offlist')}
                      title="Jump to next value not in the column's allowed values"
                    >
                      Not in allowed values ({tableHealth.offlist.length})
                    </button>
                  )}
                  {tableHealth.confirmedEmpty.length > 0 && (
                    <button
                      type="button"
                      className="workspace-health-pill is-empty"
                      onClick={() => jumpToHealthCell('confirmedEmpty')}
                      title="Jump to next confirmed-empty cell"
                    >
                      Not found ({tableHealth.confirmedEmpty.length})
                    </button>
                  )}
                </div>
              )}
            </div>
          )}
          {activeSheet === 'data' && isDataMissing && (
            <DataMissingBanner
              busy={rerunStarting}
              canRerun={allExtractableColumns.length > 0}
              onRerun={() => requestReextraction(allExtractableColumns)}
            />
          )}
          {activeSheet === 'data' && !isDataMissing && rowLimit && (
            <RowLimitBanner shown={rowLimit.shown} total={rowLimit.total} unit={rowLimit.unit} />
          )}
          {activeSheet === 'data' && skippedDocuments.length > 0 && (
            <div style={{ flex: '0 0 auto', padding: '0 8px' }}>
              <SkippedDocumentsBanner
                skippedDocuments={skippedDocuments}
                totalDocuments={skippedTotalDocuments}
                observationUnitName={session?.observation_unit?.name}
              />
            </div>
          )}
          {activeSheet === 'stats' ? (
            <div className="workspace-dashboard-wrap" style={{ height: '100%', overflow: 'auto', padding: '16px' }}>
              {session?.statistics ? (
                <StatsDashboard
                  statistics={session.statistics}
                  session={session}
                  creationMetadata={session.creation_metadata}
                  modificationHistory={session.modification_history}
                />
              ) : (
                <div className="workspace-dashboard-empty" style={{ color: 'var(--muted-foreground, #6b7280)', fontSize: 14 }}>
                  Statistics will appear once processing completes.
                </div>
              )}
            </div>
          ) : activeSheet === 'documents' ? (
            <div style={{ height: '100%', minHeight: 0, display: 'flex', flexDirection: 'column' }}>
              <div style={{ flex: 1, minHeight: 0, overflow: 'hidden' }}>
                <DocumentViewer sessionId={sessionId} refreshKey={data.total_count} skippedDocuments={skippedDocuments} />
              </div>
              {sessionId && (
                <div
                  className="border-t border-border"
                  style={{ flexShrink: 0, maxHeight: '48%', overflowY: 'auto', padding: '16px' }}
                >
                  <h3 className="text-base font-semibold mb-1">Add more documents</h3>
                  <p className="text-sm text-muted-foreground mb-3">
                    Upload additional documents and extract them with this project&apos;s existing schema. New rows are appended to the table.
                  </p>
                  {addDocsError && (
                    <Alert variant="destructive" className="mb-3">
                      <AlertDescription className="whitespace-pre-line">{addDocsError}</AlertDescription>
                    </Alert>
                  )}
                  {addDocsNotice && (
                    <Alert className="mb-3">
                      <AlertDescription className="whitespace-pre-line">{addDocsNotice}</AlertDescription>
                    </Alert>
                  )}
                  {addDocsFiles.length > 0 && (
                    <div className="mb-3 flex items-center gap-2 rounded-md border border-primary/30 bg-primary/5 px-3 py-2 text-sm text-foreground">
                      <Check className="h-4 w-4 shrink-0 text-primary" />
                      <span>
                        {addDocsFiles.length} file{addDocsFiles.length !== 1 ? 's' : ''} ready. Review the list below, then click &ldquo;Upload&rdquo; to add {addDocsFiles.length !== 1 ? 'them' : 'it'} to the project.
                      </span>
                    </div>
                  )}
                  <DocumentUpload
                    onFilesChange={handleAddDocsFilesChange}
                    uploadedFiles={addDocsFiles}
                    loading={addDocsUploading}
                    onUpload={uploadAddDocuments}
                    onCloudDocumentsAdd={addCloudDocuments}
                    canUpload={Boolean(sessionId) && !addDocsProcessing}
                    uploadResult={addDocsResult}
                    sessionId={sessionId}
                    existingDocumentCount={documents?.documents?.length ?? 0}
                    hideHeader
                  />
                  {addDocsPending && (
                    <Button
                      type="button"
                      className="w-full mt-3"
                      onClick={processAddDocuments}
                      disabled={addDocsProcessing}
                    >
                      {addDocsProcessing
                        ? 'Starting extraction\u2026'
                        : `Process ${addDocsResult?.uploaded_files?.length ?? 0} new document(s)`}
                    </Button>
                  )}
                </div>
              )}
            </div>
          ) : activeSheet !== 'monitor' ? (
            activeSheet === 'data' && showSourcePanel ? (
              <div className="workspace-data-split">
                <div className="workspace-source-panel">
                  <input
                    ref={sourceDocInputRef}
                    type="file"
                    multiple
                    accept=".txt,.md,.pdf,.doc,.docx,.rtf,.json"
                    onChange={handleAttachSourceDocs}
                    className="hidden"
                  />
                  <DocumentPreview
                    sessionId={sessionId}
                    documentName={selectedSourceDoc}
                    emptyHint="Select a row to see its source document."
                    reloadToken={sourceDocReloadToken}
                    highlightTexts={groundingHighlights}
                    scrollNonce={groundingScrollNonce}
                    uploading={attachingSourceDocs}
                    onRequestUpload={attachingSourceDocs ? undefined : () => sourceDocInputRef.current?.click()}
                    figures={
                      selectedFigures && sessionId
                        ? selectedFigures.map((f) => ({
                            url: unitsAPI.getFigureContentUrl(sessionId, f.figure_id),
                            caption: f.caption,
                          }))
                        : undefined
                    }
                  />
                </div>
                {dataGridNode}
              </div>
            ) : dataGridNode
          ) : null}

          {/*
            ScheMatiQ Monitor stays mounted (hidden, not unmounted) while another
            sheet is active, so its log history survives tab switches. It shows
            for every open project; imported projects get a read-only monitor
            (canRunPipeline=false) that tracks re-extraction runs but cannot
            start or resume a pipeline.
          */}
          {sessionId && (
            <div
              className="workspace-dashboard-wrap"
              style={{
                height: '100%',
                overflow: 'auto',
                padding: '16px',
                display: activeSheet === 'monitor' ? 'block' : 'none',
              }}
            >
              <ScheMatiQMonitor
                key={sessionId}
                sessionId={sessionId}
                canRunPipeline={canRunPipeline}
                importedSummary={canRunPipeline ? undefined : importedSummary}
                onResumeStarted={refreshSilent}
                onExtractionStarted={(columns, operationId) => {
                  // Optimistically surface the bottom-bar re-extraction banner
                  // when a run is started from the monitor tab. The subsequent
                  // reextraction_started/progress WebSocket events fill in
                  // totalDocuments and switch to the data sheet.
                  if (!operationId) return;
                  setReextraction({
                    operationId,
                    columns,
                    progress: 0,
                    processedDocuments: 0,
                    totalDocuments: 0,
                    currentColumn: columns[0],
                  });
                }}
              />
            </div>
          )}
          </>
          )}
        </section>

        {!isHomeScreen && (
          <>
            <div
              className="workspace-resizer"
              role="separator"
              aria-orientation="vertical"
              aria-label="Resize sheet and chat panes"
              onPointerDown={startDividerDrag}
              data-dragging={isDraggingDivider}
            />

            <div className="workspace-chat-pane" data-hidden={isChatHidden} data-manual-close={isChatCollapsed}>
              <ChatPanel
                key={sessionId ?? 'no-session'}
                sessionId={sessionId}
                sessionMode={sessionMode}
                status={status}
                schema={schema}
                data={data}
                onRefresh={refreshSilent}
                onEditFollowUp={notifyEditFollowUp}
                onRegisterCancelPending={(cancel) => {
                  cancelChatPendingRef.current = cancel;
                }}
                onClose={closeChat}
              />
            </div>

            {isChatHidden && (
              <button
                type="button"
                className="workspace-chat-reopen"
                onClick={openChat}
                title="Open chat"
                aria-label="Open chat"
              >
                <Bot className="h-4 w-4" />
              </button>
            )}
          </>
        )}
      </div>

      {!isHomeScreen && (
      <div className="workspace-bottombar">
        <div className="workspace-bottombar-tabs">
          {SHEETS.map((sheet, index, sheets) => (
            <Fragment key={sheet.id}>
              {index > 0 && sheets[index - 1].group !== sheet.group && (
                <span className="workspace-sheet-tab-divider" aria-hidden="true" />
              )}
              <button
                className="workspace-sheet-tab"
                data-active={activeSheet === sheet.id}
                data-group={sheet.group}
                onClick={() => setActiveSheet(sheet.id)}
              >
                {sheet.label}
              </button>
            </Fragment>
          ))}
        </div>

        <Tooltip>
          <TooltipTrigger asChild>
            <div className="workspace-topbar-question" tabIndex={0}>
              {topbarQuestion || (sessionId ? `Session ${sessionId.slice(0, 8)}` : 'No project open')}
            </div>
          </TooltipTrigger>
          <TooltipContent
            side="top"
            align="start"
            className="workspace-topbar-question-tooltip"
          >
            {topbarQuestion || (sessionId ? `Session ${sessionId}` : 'No project open')}
          </TooltipContent>
        </Tooltip>

        <div className="workspace-topbar-status" title={bottombarStatus}>
          {status || reextraction ? (
            <>
              <Progress value={bottombarProgress} className="h-2.5" />
              <span className="workspace-topbar-percent">{bottombarProgress}%</span>
              {reextraction && (
                <Button
                  size="sm"
                  variant="outline"
                  onClick={stopReextraction}
                  disabled={stoppingReextraction}
                  aria-label="Stop re-extraction"
                >
                  {stoppingReextraction ? <Loader2 className="h-4 w-4 animate-spin" /> : <X className="h-4 w-4" />}
                  {stoppingReextraction ? 'Stopping…' : 'Stop'}
                </Button>
              )}
            </>
          ) : (
            <span className="workspace-topbar-status-empty">No status</span>
          )}
        </div>

        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <Button size="icon" variant="ghost" aria-label="Workspace menu">
              <MoreVertical className="h-4 w-4" />
            </Button>
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end" className="w-64">
            <DropdownMenuLabel>Project</DropdownMenuLabel>
            {sessionId && (
              <DropdownMenuItem onClick={() => navigate(`/visualize/${sessionId}?mode=${sessionMode}`)}>
                <Table2 className="h-4 w-4" />
                Classic Visualizer
              </DropdownMenuItem>
            )}
            <DropdownMenuSeparator />
            <DropdownMenuItem onClick={() => navigate('/classic')}>
              <FileUp className="h-4 w-4" />
              Existing Start Page
            </DropdownMenuItem>
            <DropdownMenuSeparator />
            <DropdownMenuLabel>Workspace</DropdownMenuLabel>
            <DropdownMenuItem onClick={() => setDetailsDialogOpen(true)} disabled={!sessionId}>
              <Table2 className="h-4 w-4" />
              Project Details
            </DropdownMenuItem>
            <DropdownMenuItem onClick={estimateCurrentCost} disabled={!sessionId}>
              <Sparkles className="h-4 w-4" />
              Estimate Cost
            </DropdownMenuItem>
            <DropdownMenuItem onClick={openChat}>
              <Bot className="h-4 w-4" />
              Show Chat
            </DropdownMenuItem>
            <DropdownMenuItem onClick={splitView}>
              <ChevronDown className="h-4 w-4 rotate-90" />
              Split View
            </DropdownMenuItem>
            <DropdownMenuSeparator />
            <DropdownMenuLabel>Status</DropdownMenuLabel>
            <div className="px-2 py-1.5 text-xs text-muted-foreground">
              <div>{sessionMode} / {status?.status || 'no project'}</div>
              {sessionId && <div>Session {sessionId.slice(0, 8)}</div>}
            </div>
          </DropdownMenuContent>
        </DropdownMenu>
      </div>
      )}

      <input
        ref={importInputRef}
        type="file"
        className="hidden"
        accept=".json,.jsonl,.csv,.zip,.schematiq.json,application/json,text/csv,application/zip"
        onChange={(event) => {
          const file = event.target.files?.[0];
          if (file) importExistingProject(file);
        }}
      />

      <NewProjectDialog
        open={projectDialogOpen}
        onOpenChange={setProjectDialogOpen}
        onCreated={() => {
          setActiveSheet('data');
          refresh();
        }}
      />

      <KeyboardShortcutsDialog open={shortcutsOpen} onOpenChange={setShortcutsOpen} />

      <CommandPalette
        open={commandPaletteOpen}
        onOpenChange={setCommandPaletteOpen}
        items={commandPaletteItems}
      />

      <ColumnInspectorDrawer
        open={columnInspector.open}
        mode={columnInspector.mode}
        column={inspectedColumnObj}
        sessionId={sessionId}
        data={activeDataSet}
        onOpenChange={(open) => setColumnInspector((prev) => ({ ...prev, open }))}
        onSaved={(colName) => {
          notifyEditFollowUp('schema', [colName]);
          void refresh({ silent: true });
        }}
        onSaveAndReextract={(colName) => {
          void refresh({ silent: true }).then(() => {
            requestReextraction([colName]);
          });
        }}
        // Same undoable path as the context menu and Schema sheet; it toasts and
        // refreshes the schema itself.
        onDeleteColumn={(colName) => {
          if (deleteColumnsRef.current) {
            deleteColumnsRef.current([colName]);
          } else {
            toast({ title: 'Column delete failed', description: 'Open the Data sheet and try again.', variant: 'destructive' });
          }
        }}
      />

      <ProjectDetailsDialog
        open={detailsDialogOpen}
        onOpenChange={setDetailsDialogOpen}
        sessionId={sessionId}
        sessionMode={sessionMode}
        status={status}
        schema={schema}
        documents={documents}
        config={config}
        costEstimate={costEstimate}
      />

      <CiteDialog open={citeOpen} onOpenChange={setCiteOpen} />

      <ReportIssueDialog
        open={reportOpen}
        onOpenChange={setReportOpen}
        sessionId={sessionId}
        sessionMode={sessionMode}
        activeSheet={activeSheet}
      />

      <Dialog open={costDialogOpen} onOpenChange={setCostDialogOpen}>
        <DialogContent className="max-w-lg">
          <DialogHeader>
            <DialogTitle>Estimated Project Cost</DialogTitle>
            <DialogDescription>
              {costEstimate ? formatCost(costEstimate) : 'Cost estimate breakdown for this session.'}
            </DialogDescription>
          </DialogHeader>
          {costEstimate && <CostBreakdown estimate={costEstimate} />}
          <DialogFooter>
            <Button type="button" variant="outline" onClick={() => setCostDialogOpen(false)}>
              Close
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <Dialog
        open={Boolean(reextractConfirm)}
        onOpenChange={(open) => {
          if (!open) {
            setReextractConfirm(null);
            setReextractAvailability(null);
          }
        }}
      >
        <DialogContent>
          <DialogHeader>
            <DialogTitle>Re-extract values?</DialogTitle>
            <DialogDescription>
              {reextractConfirm
                ? `Re-extract ${reextractConfirm.columns.length} column(s): ${reextractConfirm.columns.join(', ')}. This runs the extraction model over your source documents. Other columns stay unchanged.`
                : ''}
            </DialogDescription>
          </DialogHeader>

          {sessionId && (reextractAvailabilityLoading || reextractAvailability) && (
            <div className="py-1">
              <MissingDocumentsSection
                sessionId={sessionId}
                availability={reextractAvailability}
                loading={reextractAvailabilityLoading}
                onRefresh={runReextractPrecheck}
              />
              {reextractAvailability && !reextractAvailability.can_proceed && (
                <p className="text-xs text-muted-foreground mt-2">
                  Re-extraction needs at least one source document. Upload the
                  files listed above — names must match the originals — then Confirm.
                </p>
              )}
            </div>
          )}

          <DialogFooter>
            <Button
              variant="outline"
              onClick={() => {
                setReextractConfirm(null);
                setReextractAvailability(null);
              }}
              disabled={rerunStarting}
            >
              Cancel
            </Button>
            <Button
              onClick={confirmReextraction}
              disabled={
                rerunStarting ||
                reextractAvailabilityLoading ||
                Boolean(reextractAvailability && !reextractAvailability.can_proceed)
              }
            >
              {rerunStarting ? <Loader2 className="h-4 w-4 animate-spin" /> : <Check className="h-4 w-4" />}
              Confirm
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      {/* Table feedback widget (release mode only) — parity with the classic flow */}
      {!developerMode && sessionId && (
        <TableFeedbackWidget
          sessionId={sessionId}
          sessionStatus={session?.status || ''}
          activeTab={activeSheet}
          tableRowCount={data?.total_count || 0}
          tableColumnCount={session?.columns?.length || 0}
          // Sheet side, clear of the 52px bottombar, so it never lands on the
          // chat composer in the bottom-right of the workspace.
          anchorClassName="fixed bottom-20 left-6 z-50"
        />
      )}
    </div>
  );
}

export default Workspace;
