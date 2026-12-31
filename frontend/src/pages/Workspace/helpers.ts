import {
  observationUnitFromValue,
  retrieverIsCustomized,
  type AdvancedSettingsValue,
} from '@/components/AdvancedSettings/AdvancedSettingsFields';
import type {
  ChatToolInfo,
  ChatTurnMessage,
  ColumnInfo,
  CostEstimate,
  DataRow,
  PaginatedData,
  ScheMatiQConfig,
  ScheMatiQStatus,
  SchemaData,
  VisualizationSession,
} from '@/types';

import { extractDisplayValue } from '@/components/DataTable/utils/valueUtils';

import {
  COL_WIDTH_MAX,
  COL_WIDTH_MIN,
  OBSERVATION_UNIT_FIELD_TOOLTIPS,
  SCHEMA_COLUMN_HEADER_INFO_ICON,
  WORKSPACE_DEFAULT_ADVANCED,
} from './constants';
import type {
  CellFormat,
  CellUpdate,
  DocumentSourceInput,
  RowDensity,
  SheetColumn,
  SheetSelection,
  WorkspaceMessage,
  WorkspaceSessionMode,
  WrongCellScope,
} from './types';

// Shared pure helper functions for the Workspace page and its sub-components.

// Source-document provenance shown in the Data sheet. We display the file name
// only — never a full path — so loaded projects and ScheMatiQ runs read the
// same way. Handles both POSIX and Windows separators.
export const documentDisplayName = (value?: string | null): string => {
  if (!value) return '';
  const parts = String(value).split(/[\\/]/);
  return (parts[parts.length - 1] || String(value)).trim();
};
export function escapeHtmlAttribute(value: string): string {
  return value
    .replace(/&/g, '&amp;')
    .replace(/"/g, '&quot;')
    .replace(/</g, '&lt;');
}

export function escapeHtmlText(value: string): string {
  return value
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;');
}

// Shared markup for a "label + hover-help icon" pair. Used both in
// Handsontable column headers and in the observation-unit `field` cells; the
// label truncates with an ellipsis while the icon stays pinned, and the
// tooltip text rides on data-tooltip for the body-level tooltip to render.
export function infoLabelMarkup(rawLabel: string, tooltip: string): string {
  const label = escapeHtmlText(rawLabel);
  const escaped = escapeHtmlAttribute(tooltip);
  return (
    `<span class="workspace-col-header-wrap">` +
    `<span class="workspace-col-header-label" dir="auto">${label}</span>` +
    `<span class="workspace-col-header-info" data-tooltip="${escaped}" aria-label="${escaped}" tabindex="0" role="img">${SCHEMA_COLUMN_HEADER_INFO_ICON}</span>` +
    `</span>`
  );
}

// Labels carry dir="auto" so a Hebrew/Arabic header orders its punctuation and
// truncates at its end (the left), not its start, inside the LTR grid.
export function formatSheetColHeader(column: SheetColumn): string {
  if (!column.headerTooltip) return `<span dir="auto">${escapeHtmlText(column.label)}</span>`;
  return infoLabelMarkup(column.label, column.headerTooltip);
}

// Handsontable renderer for the observation-unit `field` column: renders the
// field name plus a hover-help icon when a description exists, otherwise plain
// text. The column is read-only, so taking over the cell content is safe.
export function renderObservationUnitFieldCell(
  _instance: unknown,
  td: HTMLTableCellElement,
  _row: number,
  _col: number,
  _prop: string | number,
  value: unknown,
): void {
  const field = value == null ? '' : String(value);
  const tooltip = OBSERVATION_UNIT_FIELD_TOOLTIPS[field];
  if (!tooltip) {
    td.textContent = field;
    return;
  }
  td.innerHTML = infoLabelMarkup(field, tooltip);
}
export const selectionsEqual = (a: SheetSelection, b: SheetSelection) => {
  if (a === b) return true;
  if (!a || !b) return false;
  return a.sheet === b.sheet
    && a.fromRow === b.fromRow
    && a.toRow === b.toRow
    && a.fromCol === b.fromCol
    && a.toCol === b.toCol;
};

export const selectionArea = (selection: SheetSelection) => {
  if (!selection) return 0;
  return (selection.toRow - selection.fromRow + 1) * (selection.toCol - selection.fromCol + 1);
};

// Union of column indices covered by Handsontable's `getSelected()` ranges
// (each `[r1, c1, r2, c2]`). Row bounds are ignored -- this is only safe to
// use when the caller doesn't need row/column pairing (e.g. whole-column
// operations like column delete). Do not use it to derive a row index union
// too: flattening multi-range selections into separate row and column unions
// and then crossing them back together produces (row, col) pairs that were
// never actually selected -- see emptyCellScope below, which instead walks
// each range's own row x col rectangle.
export function selectedColumnIndices(selection: number[][]): number[] {
  const cols = new Set<number>();
  for (const range of selection) {
    const [, c1, , c2] = range;
    const fromCol = Math.min(c1, c2);
    const toCol = Math.max(c1, c2);
    for (let c = fromCol; c <= toCol; c += 1) if (c >= 0) cols.add(c);
  }
  return Array.from(cols);
}

// Resolve the real schema-column keys (never provenance/grouping columns like
// _row_name / _source_document) covered by a set of grid column indices.
export function schemaColumnKeysForCols(
  colIndices: number[],
  sheetColumns: SheetColumn[],
  schemaColumns: ColumnInfo[],
): string[] {
  const keys = colIndices
    .map((c) => sheetColumns[c]?.key)
    .filter((key): key is string => Boolean(key) && !key.startsWith('_'));
  return keys.filter((key) => schemaColumns.some((col) => col.name === key));
}

// Resolve the "Fill empty cells" scope for a Handsontable selection: the
// unit-row names and schema-column keys covered AND still blank. Cells that
// already hold a value are excluded from both sets, so a row/column that is
// entirely filled in never appears in the result, and a selection with
// nothing blank resolves to null (used to disable the menu item).
// Walks each selection range's own row x col rectangle (rather than a
// flattened row-index union crossed with a column-index union) so a
// multi-range (ctrl+click) selection never pulls in a (row, col) pair that
// wasn't actually part of any selected range.
// `toPhysicalRow` translates visual -> physical row (pass the grid instance's
// own mapper so sorting/filtering don't shift which rows are meant); omit it
// when visual and physical rows are already the same (no active sort/filter).
export function emptyCellScope(
  selection: number[][],
  dataRows: Array<Record<string, string>>,
  sheetColumns: SheetColumn[],
  schemaColumns: ColumnInfo[],
  toPhysicalRow?: (visualRow: number) => number,
): { rows: string[]; columns: string[] } | null {
  const rowNames = new Set<string>();
  const columnKeys = new Set<string>();

  // A column's key and whether it's a real (non-provenance) schema column
  // depend only on its index -- never on the row or which range it's in --
  // so resolve that once per column here instead of re-deriving it (including
  // the schemaColumns scan) for every row that happens to cover it.
  const columnKeyByIndex: Array<string | undefined> = sheetColumns.map((column) => {
    const key = column.key;
    if (!key || key.startsWith('_')) return undefined;
    return schemaColumns.some((c) => c.name === key) ? key : undefined;
  });

  for (const range of selection) {
    const [r1, c1, r2, c2] = range;
    const fromRow = Math.min(r1, r2);
    const toRow = Math.max(r1, r2);
    const fromCol = Math.min(c1, c2);
    const toCol = Math.max(c1, c2);

    for (let visualRow = fromRow; visualRow <= toRow; visualRow += 1) {
      const physicalRow = toPhysicalRow ? toPhysicalRow(visualRow) : visualRow;
      if (physicalRow == null || physicalRow < 0) continue;
      const rowData = dataRows[physicalRow];
      const rowName = String(rowData?._row_name || '').trim();
      if (!rowData || !rowName) continue;

      for (let col = fromCol; col <= toCol; col += 1) {
        const key = columnKeyByIndex[col];
        if (!key) continue;
        const value = rowData[key];
        if (value != null && String(value).trim() !== '') continue; // already filled

        rowNames.add(rowName);
        columnKeys.add(key);
      }
    }
  }

  if (rowNames.size === 0 || columnKeys.size === 0) return null;
  return { rows: Array.from(rowNames), columns: Array.from(columnKeys) };
}

// Resolve the "Wrong, try again" scope: every cell covered by the current
// selection, filled or not (unlike emptyCellScope, values are never
// inspected). Only safe for a single, contiguous drag-rectangle -- for that
// one range, rows x columns IS exactly the selected cell set. A multi-range
// (ctrl+click) selection is refused (returns null) because unioning multiple
// ranges' rows and columns together would sweep in cells that were never
// actually selected (see emptyCellScope's comment above), and this resolver
// has no only_empty guard downstream to protect them from being overwritten.
// When the selection resolves to exactly one (row, column) pair, its current
// value is returned as `previousValue` so the caller can tell the model
// specifically what it got wrong, instead of only a generic "try again" note
// -- left undefined for a multi-cell selection, where a single prior value
// wouldn't apply to every cell in scope.
export function selectedCellScope(
  selection: number[][],
  dataRows: Array<Record<string, string>>,
  sheetColumns: SheetColumn[],
  schemaColumns: ColumnInfo[],
  toPhysicalRow?: (visualRow: number) => number,
): WrongCellScope | null {
  if (selection.length !== 1) return null;

  const rowNames = new Set<string>();
  const columnKeys = new Set<string>();
  let cellCount = 0;
  let lastValue: string | undefined;

  const columnKeyByIndex: Array<string | undefined> = sheetColumns.map((column) => {
    const key = column.key;
    if (!key || key.startsWith('_')) return undefined;
    return schemaColumns.some((c) => c.name === key) ? key : undefined;
  });

  const [r1, c1, r2, c2] = selection[0];
  const fromRow = Math.min(r1, r2);
  const toRow = Math.max(r1, r2);
  const fromCol = Math.min(c1, c2);
  const toCol = Math.max(c1, c2);

  for (let visualRow = fromRow; visualRow <= toRow; visualRow += 1) {
    const physicalRow = toPhysicalRow ? toPhysicalRow(visualRow) : visualRow;
    if (physicalRow == null || physicalRow < 0) continue;
    const rowData = dataRows[physicalRow];
    const rowName = String(rowData?._row_name || '').trim();
    if (!rowData || !rowName) continue;

    for (let col = fromCol; col <= toCol; col += 1) {
      const key = columnKeyByIndex[col];
      if (!key) continue;
      rowNames.add(rowName);
      columnKeys.add(key);
      cellCount += 1;
      lastValue = rowData[key];
    }
  }

  if (rowNames.size === 0 || columnKeys.size === 0) return null;
  return {
    rows: Array.from(rowNames),
    columns: Array.from(columnKeys),
    previousValue: cellCount === 1 ? String(lastValue ?? '').trim() : undefined,
  };
}

/**
 * Stable per-row ids for Data-sheet cell formatting: unit name plus source
 * document, with an occurrence suffix when the same pair repeats. Grid
 * position is not used, so a format follows its row through sorting and
 * filtering.
 */
export function dataRowFormatIds(rows: ReadonlyArray<DataRow>): string[] {
  const seen = new Map<string, number>();
  return rows.map((row) => {
    const name = row.row_name || row._unit_name || '';
    const doc = row._source_document || row._parent_document || row.papers?.[0] || '';
    const base = !name && !doc && row._row_index != null ? `#${row._row_index}` : `${name}|${doc}`;
    const count = seen.get(base) ?? 0;
    seen.set(base, count + 1);
    return count === 0 ? base : `${base}~${count}`;
  });
}

export const getCellFormatClasses = (format?: CellFormat) => {
  if (!format) return '';
  return [
    format.fontFamily ? `workspace-cell-font-${format.fontFamily.toLowerCase()}` : '',
    format.fontSize ? `workspace-cell-size-${format.fontSize}` : '',
    format.bold === true ? 'workspace-cell-bold' : '',
    format.bold === false ? 'workspace-cell-weight-normal' : '',
    format.italic === true ? 'workspace-cell-italic' : '',
    format.italic === false ? 'workspace-cell-style-normal' : '',
    format.underline === true ? 'workspace-cell-underline' : '',
    format.underline === false ? 'workspace-cell-underline-off' : '',
    format.strikethrough === true ? 'workspace-cell-strike' : '',
    format.strikethrough === false ? 'workspace-cell-strike-off' : '',
    format.align ? `workspace-cell-align-${format.align}` : '',
  ].filter(Boolean).join(' ');
};
export function buildExportFilename(question: string, ext: string, sessionId?: string): string {
  const date = new Date().toISOString().slice(0, 10); // YYYY-MM-DD, local-agnostic
  const slug = (question || '')
    .toLowerCase()
    .replace(/[^a-z0-9\s]/g, ' ') // drop punctuation
    .split(/\s+/)
    .filter(Boolean)
    .slice(0, 3)
    .join('-');
  const stem = slug || (sessionId ? sessionId.slice(0, 8) : 'project');
  return `schematiq_${stem}_${date}.${ext}`;
}
/** Apply a single cell edit to a copy of the paginated data (optimistic UI). */
export function patchDataCell(
  data: PaginatedData,
  identity: { rowName: string; sourceDocument?: string; rowIndex?: number },
  column: string,
  value: string,
): PaginatedData {
  let changed = false;
  const rows = data.rows.map((row, idx) => {
    if (!rowMatchesEditIdentity(row, identity, idx)) return row;
    changed = true;
    return patchRowCellValue(row, column, value);
  });
  if (!changed) return data;
  return { ...data, rows };
}

export function rowMatchesEditIdentity(
  row: DataRow,
  identity: { rowName: string; sourceDocument?: string; rowIndex?: number },
  _index: number,
): boolean {
  if (!identity.rowName && identity.rowIndex != null) {
    return row._row_index === identity.rowIndex;
  }
  const name = row.row_name || row._unit_name || '';
  if (name !== identity.rowName) return false;
  if (identity.sourceDocument) {
    const src = row._source_document || row._parent_document || '';
    if (src && src !== identity.sourceDocument) return false;
  }
  return true;
}

// Diff two paginated-data snapshots into a batch of forward/inverse cell
// updates, matching rows the same way manual edits do (row_name/_unit_name +
// source document, or _row_index) and comparing the same display string the
// grid renders. Lets a bulk server-side rewrite (re-extraction, fill-empty-
// cells) be recorded as a single undoable command, exactly like a manual
// multi-cell edit.
export function diffPaginatedData(
  before: PaginatedData,
  after: PaginatedData,
): { updates: CellUpdate[]; inverseUpdates: CellUpdate[] } {
  const updates: CellUpdate[] = [];
  const inverseUpdates: CellUpdate[] = [];

  // Prefer _row_index -- an exact, unambiguous position -- over row_name +
  // sourceDocument, which two distinct rows can legitimately share (duplicate
  // or blank unit names). rowMatchesEditIdentity only falls back to rowIndex
  // when rowName is itself empty, so matching the whole snapshot through it
  // directly would let two same-named after-rows both resolve to whichever
  // before-row .find() reaches first. Only rows without an index use that
  // name-based fallback here, same as rowMatchesEditIdentity's own order.
  const beforeByIndex = new Map<number, DataRow>();
  const beforeUnindexed: DataRow[] = [];
  before.rows.forEach((row) => {
    if (row._row_index != null) beforeByIndex.set(row._row_index, row);
    else beforeUnindexed.push(row);
  });

  after.rows.forEach((afterRow) => {
    const rowName = afterRow.row_name || afterRow._unit_name || '';
    const sourceDocument = afterRow._source_document || afterRow._parent_document;
    const rowIndexId = afterRow._row_index;

    const beforeRow = rowIndexId != null
      ? beforeByIndex.get(rowIndexId)
      : beforeUnindexed.find((row) => rowMatchesEditIdentity(row, { rowName, sourceDocument, rowIndex: rowIndexId }, -1));
    if (!beforeRow) return;

    const columns = new Set([
      ...Object.keys(beforeRow.data || {}),
      ...Object.keys(afterRow.data || {}),
    ]);

    columns.forEach((column) => {
      const beforeRaw = beforeRow.data?.[column];
      const afterRaw = afterRow.data?.[column];
      const beforeValue = extractDisplayValue(beforeRaw);
      const afterValue = extractDisplayValue(afterRaw);
      if (beforeValue === afterValue) return;
      // `raw` carries the original cell object through so undo/redo can
      // restore it verbatim via restoreCell instead of updateCell -- neither
      // direction of a reextraction undo is a manual edit, so the backend
      // should not stamp manually_edited on either one (see applyCellUpdates).
      // Coerce a genuinely absent cell (undefined -- the column had no value
      // at all before/after) to null rather than leaving it undefined:
      // applyCellUpdates routes on `raw !== undefined` to pick restoreCell
      // over updateCell, and undefined would fall through to updateCell,
      // wrongly stamping manually_edited on a value nobody typed.
      updates.push({ rowName, sourceDocument, rowIndexId, column, value: afterValue, raw: afterRaw ?? null });
      inverseUpdates.push({
        rowName, sourceDocument, rowIndexId, column, value: beforeValue, raw: beforeRaw ?? null,
      });
    });
  });

  return { updates, inverseUpdates };
}

function patchRowCellValue(row: DataRow, column: string, value: string): DataRow {
  const next = { ...row };
  const cell = { answer: value, excerpts: [] as unknown[], manually_edited: true };
  if (next.data && typeof next.data === 'object') {
    next.data = { ...next.data, [column]: cell };
  } else {
    next.data = { [column]: cell };
  }
  return next;
}

export function dataEquals(a: PaginatedData, b: PaginatedData): boolean {
  if (a === b) return true;
  if (
    a.total_count !== b.total_count
    || a.filtered_count !== b.filtered_count
    || Boolean(a.data_missing) !== Boolean(b.data_missing)
    || a.rows.length !== b.rows.length
  ) {
    return false;
  }
  return JSON.stringify(a.rows) === JSON.stringify(b.rows);
}

export function chainDataCommittedCallbacks(
  pending?: (data: PaginatedData) => void,
  incoming?: (data: PaginatedData) => void,
): ((data: PaginatedData) => void) | undefined {
  if (!pending || pending === incoming) return incoming ?? pending;
  if (!incoming) return pending;
  return (data: PaginatedData) => {
    pending(data);
    incoming(data);
  };
}

export function formatFileSize(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB'];
  const index = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
  return `${(bytes / Math.pow(1024, index)).toFixed(index === 0 ? 0 : 1)} ${units[index]}`;
}

export function formatCost(estimate?: CostEstimate | null): string {
  if (!estimate) return 'No estimate available';
  const cost = estimate.total_cost_usd ?? 0;
  const calls = estimate.total_api_calls ?? 0;
  const tokens = (estimate.total_input_tokens ?? 0) + (estimate.total_output_tokens ?? 0);
  return `$${cost.toFixed(4)} estimated, ${calls} API calls, ${tokens.toLocaleString()} tokens`;
}

export function parseAllowedValues(value: unknown): string[] | undefined {
  if (Array.isArray(value)) return value.map(String).filter(Boolean);
  const text = String(value ?? '').trim();
  if (!text) return undefined;
  return text
    .split(/[,\n]/)
    .map((item) => item.trim())
    .filter(Boolean);
}
export function buildConfig(
  query: string,
  apiKey: string,
  advanced: AdvancedSettingsValue = WORKSPACE_DEFAULT_ADVANCED,
  docs: DocumentSourceInput = { mode: 'upload' },
  optOut = false,
): ScheMatiQConfig {
  const config: ScheMatiQConfig = {
    query,
    docs_path: docs.mode === 'cloud' ? docs.datasets : null,
    upload_pending: docs.mode === 'upload',
    opt_out_data_collection: optOut,
    max_keys_schema: advanced.maxKeysSchema,
    documents_batch_size: advanced.documentsBatchSize,
    batch_strategy: advanced.batchStrategy,
    schema_creation_backend: {
      provider: advanced.schemaProvider,
      model: advanced.schemaModel,
      temperature: advanced.schemaTemperature,
      api_key: apiKey || undefined,
    },
    value_extraction_backend: {
      provider: advanced.valueProvider,
      model: advanced.valueModel,
      temperature: advanced.valueTemperature,
      api_key: apiKey || undefined,
    },
    output_path: 'outputs/workspace_output.json',
    document_randomization_seed: advanced.seed,
    skip_value_extraction: advanced.skipValueExtraction,
    enable_figure_extraction: advanced.enableFigureExtraction ?? false,
    initial_observation_unit: observationUnitFromValue(advanced),
    max_units_per_document: advanced.maxUnitsPerDocument ?? undefined,
    review_observation_unit: advanced.observationUnitMode === 'auto' ? advanced.reviewObservationUnit : undefined,
    initial_schema: advanced.initialSchemaData ?? undefined,
    initial_schema_path: !advanced.initialSchemaData ? advanced.initialSchemaPath : undefined,
  };

  if (advanced.convergenceThreshold != null) {
    config.convergence_threshold = advanced.convergenceThreshold;
  }

  if (retrieverIsCustomized(advanced)) {
    config.retriever = {
      type: 'embedding',
      model_name: advanced.retrieverModelName,
      passage_words: advanced.retrieverPassageWords,
      overlap: advanced.retrieverOverlap,
      k: advanced.retrieverK,
      enable_dynamic_k: true,
      dynamic_k_threshold: advanced.retrieverDynamicK,
      dynamic_k_minimum: 3,
    };
  }

  return config;
}

export function schemaFromLoadSession(session: VisualizationSession | null): SchemaData | null {
  if (!session) return null;
  return {
    query: session.schema_query || '',
    schema: session.columns || [],
    metadata: {
      imported_from_csv: session.metadata?.extracted_schema?.metadata?.imported_from_csv,
      original_session_id: session.metadata?.extracted_schema?.metadata?.original_session_id,
      generated_timestamp: session.metadata?.extracted_schema?.metadata?.generated_timestamp,
      import_timestamp: session.metadata?.extracted_schema?.metadata?.import_timestamp,
    },
    observation_unit: session.observation_unit,
    llm_configuration: session.metadata?.extracted_schema?.llm_configuration,
  };
}

export function statusFromLoadSession(session: VisualizationSession | null): ScheMatiQStatus | null {
  if (!session) return null;
  const completed = session.status === 'completed' || session.status === 'schema_extracted';
  const isSchemaReady = session.status === 'schema_ready';
  // status='processing' or 'schema_ready' on an UPLOAD-type session only happens
  // mid schema rediscovery (see /load/rediscover) — a plain import never reaches
  // them (it uses 'processing_documents'). Mirror backend get_status(), which
  // maps SCHEMA_READY -> 'processing' so the stepper, Stop button, and live
  // row_completed updates stay active during extraction before promotion.
  const normalizedStatus = isSchemaReady ? 'processing' : session.status;
  const currentStep = completed
    ? 'Imported project loaded'
    : isSchemaReady
      ? 'Extracting values'
      : session.status === 'processing'
        ? 'Rediscovering schema…'
        : session.status;
  return {
    session_id: session.id,
    status: normalizedStatus,
    progress: completed ? 1 : 0,
    current_step: currentStep,
    steps_completed: completed ? 1 : 0,
    total_steps: 1,
    schema_completed: isSchemaReady || Boolean(session.columns?.length),
    columns_discovered: session.columns?.length || 0,
    total_documents: session.statistics?.total_documents || session.metadata?.uploaded_documents?.length || 0,
    processed_documents: isSchemaReady
      ? (session.metadata?.processed_documents ?? 0)
      : (session.metadata?.processed_documents || session.statistics?.total_documents || 0),
  };
}

export type WorkspaceChromeStatusInput = {
  sessionId?: string;
  loading: boolean;
  sessionMissing: boolean;
  status: ScheMatiQStatus | null;
  sessionMode: WorkspaceSessionMode;
  rowCount: number;
  schema: SchemaData | null;
};

export function formatWorkspaceChromeStatus({
  sessionId,
  loading,
  sessionMissing,
  status,
  sessionMode,
  rowCount,
  schema,
}: WorkspaceChromeStatusInput): string {
  if (!sessionId) return 'No project open';
  if (loading) return 'Loading…';

  const rawStatus = status?.status || '';
  const isDone = rawStatus === 'completed' || rawStatus === 'schema_extracted' || rawStatus === 'stopped';
  const isFailed = rawStatus === 'error' || rawStatus === 'failed';

  if (sessionMissing) return 'Project not found';
  if (isFailed) return 'Extraction failed';

  // Still working: surface a live, human label instead of the raw status key.
  if (!isDone) {
    // An UPLOAD-type session only ever reaches status='processing' via
    // /load/rediscover (see useReextraction) — a plain import never sets
    // this status. Label it distinctly so "Rediscover schema" doesn't
    // misleadingly read as "Importing…" for the run's whole duration.
    if (sessionMode === 'load') {
      return rawStatus === 'processing' ? 'Rediscovering schema…' : 'Importing…';
    }
    return 'Extracting…';
  }

  // Done: replace the status word (which just repeats what the visible table
  // already shows) with useful context — where the data came from + its size.
  const source = sessionMode === 'load' ? 'Imported file' : 'Extracted from documents';
  const colCount = status?.columns_discovered ?? schema?.schema?.length ?? 0;
  const parts = [source];
  if (rowCount > 0) parts.push(`${rowCount} ${rowCount === 1 ? 'row' : 'rows'}`);
  if (colCount > 0) parts.push(`${colCount} ${colCount === 1 ? 'column' : 'columns'}`);
  return parts.join(' · ');
}
export function mapChatTurnMessage(message: ChatTurnMessage): WorkspaceMessage {
  return {
    id: message.id,
    role: message.role,
    content: message.content,
    kind: message.kind,
    toolName: message.tool_name,
    toolStatus: message.tool_status,
  };
}

export function formatToolsList(tools: ChatToolInfo[]): string {
  if (!tools.length) {
    return 'No tools are available in the current context.';
  }
  return tools
    .map((tool) => {
      const badge = tool.cost_class === 'expensive' ? ' [cost]' : '';
      const status = tool.available ? '' : ' (planned)';
      // Markdown list item; the name is inline code so underscores in tool
      // names (e.g. edit_observation_unit) are not parsed as emphasis.
      return `- \`${tool.name}\`${badge}${status}: ${tool.description}`;
    })
    .join('\n');
}

// The concurrency limiter answers 503 when the server is at capacity. That is a
// "come back shortly" condition, not a failure of the thing the user asked for,
// and it was only being distinguished in one of the three Workspace entry points
// that can provoke it -- so re-extraction and project start reported it as
// though the operation itself had broken.
export const SERVER_BUSY_MESSAGE =
  'The server is at capacity right now. Nothing was lost -- try again in a few minutes.';

export function describeRequestError(
  err: unknown,
  fallback: string,
): { message: string; isBusy: boolean; code?: string } {
  const response = (err as { response?: { status?: number; data?: { detail?: unknown } } })?.response;
  const rawDetail = response?.data?.detail;
  // `detail` is usually a plain string, but a few backend errors (e.g.
  // ConfirmedEmptyScopeError on /schema/reextract) send {message, code} so the
  // caller can react to the specific error, not just display text.
  const detailObj = rawDetail && typeof rawDetail === 'object' ? (rawDetail as Record<string, unknown>) : null;
  let detail = '';
  if (typeof rawDetail === 'string') {
    detail = rawDetail;
  } else if (typeof detailObj?.message === 'string') {
    detail = detailObj.message;
  }
  const code = typeof detailObj?.code === 'string' ? detailObj.code : undefined;
  if (response?.status === 503) {
    // Prefer the server's wording when it sent any; it names the limit.
    return { message: detail || SERVER_BUSY_MESSAGE, isBusy: true, code };
  }
  return {
    message: detail || (err as { message?: string })?.message || fallback,
    isBusy: false,
    code,
  };
}

export type SchemaSpareRowField = 'definition' | 'rationale' | 'allowed_values';

export const SCHEMA_SPARE_ROW_FIELDS: readonly SchemaSpareRowField[] = [
  'definition',
  'rationale',
  'allowed_values',
];

export interface SchemaSpareRowState {
  draft: Record<SchemaSpareRowField, string>;
  creatingColumnName: string | null;
  queuedEdits: Partial<Record<SchemaSpareRowField, string>>;
}

export function createEmptySchemaSpareRowState(): SchemaSpareRowState {
  return {
    draft: {
      definition: '',
      rationale: '',
      allowed_values: '',
    },
    creatingColumnName: null,
    queuedEdits: {},
  };
}

export function hasSchemaSpareRowDraft(state: SchemaSpareRowState): boolean {
  return SCHEMA_SPARE_ROW_FIELDS.some((field) => state.draft[field].trim() !== '');
}

export function isSchemaSpareRowField(key: string): key is SchemaSpareRowField {
  return (SCHEMA_SPARE_ROW_FIELDS as readonly string[]).includes(key);
}

export function recordSchemaSpareRowEdit(
  state: SchemaSpareRowState,
  field: SchemaSpareRowField,
  value: unknown,
): SchemaSpareRowState {
  const normalized = String(value ?? '');
  if (state.creatingColumnName) {
    return {
      ...state,
      queuedEdits: {
        ...state.queuedEdits,
        [field]: normalized,
      },
    };
  }
  return {
    ...state,
    draft: {
      ...state.draft,
      [field]: normalized,
    },
  };
}

export function consumeSchemaSpareRowForCreate(
  state: SchemaSpareRowState,
  rawName: unknown,
  readLiveCell?: (field: SchemaSpareRowField) => string,
): {
  nextState: SchemaSpareRowState;
  addColumnPayload: {
    name: string;
    definition: string;
    rationale?: string;
    allowed_values?: string[];
  };
} | null {
  const name = String(rawName ?? '').trim();
  if (!name) return null;

  const readMerged = (field: SchemaSpareRowField): string => {
    const live = readLiveCell ? String(readLiveCell(field) ?? '') : '';
    return live.trim() !== '' ? live : state.draft[field];
  };

  const definition = readMerged('definition').trim();
  const rationale = readMerged('rationale').trim();
  const allowedValues = parseAllowedValues(readMerged('allowed_values'));

  return {
    nextState: {
      draft: {
        definition: '',
        rationale: '',
        allowed_values: '',
      },
      creatingColumnName: name,
      queuedEdits: {},
    },
    addColumnPayload: {
      name,
      definition,
      rationale: rationale || undefined,
      allowed_values:
        allowedValues && allowedValues.length > 0 ? allowedValues : undefined,
    },
  };
}

export function finishSchemaSpareRowCreate(state: SchemaSpareRowState): {
  nextState: SchemaSpareRowState;
  columnName: string | null;
  queuedEdits: Partial<Record<SchemaSpareRowField, string>>;
} {
  return {
    nextState: createEmptySchemaSpareRowState(),
    columnName: state.creatingColumnName,
    queuedEdits: { ...state.queuedEdits },
  };
}

export function rollbackSchemaSpareRowCreate(
  state: SchemaSpareRowState,
  failedPayload: {
    definition: string;
    rationale?: string;
    allowed_values?: string[];
  },
): SchemaSpareRowState {
  const baseDraft: Record<SchemaSpareRowField, string> = {
    definition: failedPayload.definition || '',
    rationale: failedPayload.rationale || '',
    allowed_values: Array.isArray(failedPayload.allowed_values)
      ? failedPayload.allowed_values.join(', ')
      : '',
  };
  return {
    draft: {
      definition: state.queuedEdits.definition ?? baseDraft.definition,
      rationale: state.queuedEdits.rationale ?? baseDraft.rationale,
      allowed_values: state.queuedEdits.allowed_values ?? baseDraft.allowed_values,
    },
    creatingColumnName: null,
    queuedEdits: {},
  };
}

// --- Values outside a category column's allowed_values ---------------------

const NON_CATEGORY_KINDS = new Set(['identifier', 'free_text', 'number', 'date']);

function offListKey(value: string): string {
  let text = value.trim().toLowerCase().replace(/\s+/g, ' ');
  // Sentence punctuation the model adds after a label ("Yes." -> "yes").
  text = text.replace(/[.,;:!?]+$/, '').trim();
  return text;
}

/**
 * The allowed values to check a data column against, or null when the column
 * is not a category. Only a category holds a closed list: an identifier,
 * free_text, number, or date column never gets an off-list mark. Older
 * columns without value_kind count as a category when they list 2+ values
 * (a single value is a constraint such as "number" or "date", not a list).
 */
export function categoryAllowedKeys(column: {
  allowed_values?: string[] | null;
  value_kind?: string | null;
}): Set<string> | null {
  const values = Array.isArray(column.allowed_values) ? column.allowed_values : [];
  const kind = column.value_kind ?? null;
  if (kind && NON_CATEGORY_KINDS.has(kind)) return null;
  if (kind !== 'category' && values.length < 2) return null;
  const keys = new Set(values.map((v) => offListKey(String(v))).filter(Boolean));
  return keys.size > 0 ? keys : null;
}

function cellAnswer(value: unknown): unknown {
  if (value && typeof value === 'object' && !Array.isArray(value) && 'answer' in (value as object)) {
    return (value as { answer?: unknown }).answer;
  }
  return value;
}

/**
 * Whether a data cell holds a value that is not in the column's list. Empty
 * cells are not off-list. A list answer is off-list when any item is.
 */
export function isOffListValue(value: unknown, allowedKeys: Set<string>): boolean {
  const answer = cellAnswer(value);
  const items = Array.isArray(answer) ? answer : [answer];
  return items.some((item) => {
    if (item === null || item === undefined) return false;
    const key = offListKey(String(item));
    return key !== '' && !allowedKeys.has(key);
  });
}

const NOT_FOUND_PLACEHOLDER_RE = /^not\s*found$/i;

export interface SmartColumnWidthOptions {
  label: string;
  values: Array<string | null | undefined>;
  valueKind?: string | null;
  allowedValues?: string[] | null;
  hasHeaderTooltip?: boolean;
  minWidth?: number;
  maxWidth?: number;
  sampleLimit?: number;
}

/**
 * Compute an initial pixel width for a data column from its header and a P85
 * sample of its non-empty cell values. Short/categorical columns stay compact
 * instead of wasting horizontal space, while long prose columns widen up to
 * `maxWidth` so they wrap into far fewer lines.
 */
export function computeSmartColumnWidth({
  label,
  values,
  valueKind,
  allowedValues,
  hasHeaderTooltip = false,
  minWidth = COL_WIDTH_MIN,
  maxWidth = COL_WIDTH_MAX,
  sampleLimit = 100,
}: SmartColumnWidthOptions): number {
  const clamp = (n: number, lo: number, hi: number) => Math.max(lo, Math.min(hi, n));

  // Header floor: label width + sort/filter dropdown button + optional info icon.
  const headerCharPx = 7.4;
  const headerChrome = 48 + (hasHeaderTooltip ? 20 : 0);
  const headerWidth = clamp(Math.ceil(label.trim().length * headerCharPx + headerChrome), minWidth, Math.min(240, maxWidth));

  // Collect up to `sampleLimit` meaningful non-empty cell lengths.
  const lengths: number[] = [];
  for (let i = 0; i < values.length && lengths.length < sampleLimit; i += 1) {
    const raw = values[i];
    if (raw == null) continue;
    const trimmed = String(raw).trim();
    if (!trimmed || NOT_FOUND_PLACEHOLDER_RE.test(trimmed)) continue;
    lengths.push(trimmed.length);
  }

  // Before data arrives, fall back to schema allowed_values when present so
  // categorical columns already size sensibly during initial load.
  if (lengths.length === 0 && Array.isArray(allowedValues) && allowedValues.length > 0) {
    for (const v of allowedValues) {
      const trimmed = String(v ?? '').trim();
      if (trimmed) lengths.push(trimmed.length);
    }
  }

  if (lengths.length === 0) {
    return Math.round(headerWidth);
  }

  lengths.sort((a, b) => a - b);
  const p85Index = Math.min(lengths.length - 1, Math.floor(0.85 * (lengths.length - 1)));
  const p85 = lengths[p85Index];

  let contentWidth: number;
  if (p85 <= 20) {
    // Short categorical / identifier / numeric values: keep tight.
    contentWidth = Math.ceil(p85 * 7.4 + 34);
  } else if (p85 <= 70) {
    // Medium phrases: interpolate smoothly from ~182px up to ~270px.
    contentWidth = Math.ceil(182 + ((p85 - 20) / 50) * 88);
  } else {
    // Long prose: widen toward maxWidth so wrapped height drops sharply.
    const extra = Math.min(1, (p85 - 70) / 180);
    contentWidth = Math.ceil(270 + extra * (maxWidth - 270));
  }

  if (valueKind === 'number' || valueKind === 'date') {
    contentWidth = Math.min(contentWidth, 170);
  }

  return Math.round(clamp(Math.max(headerWidth, contentWidth), minWidth, maxWidth));
}

export const ROW_DENSITY_ORDER: readonly RowDensity[] = ['compact', 'balanced', 'expanded'];

export function nextRowDensity(current: RowDensity): RowDensity {
  const idx = ROW_DENSITY_ORDER.indexOf(current);
  return ROW_DENSITY_ORDER[(idx + 1) % ROW_DENSITY_ORDER.length];
}

export function parseStoredRowDensity(
  storedDensity: string | null,
  legacyCompact: string | null,
): RowDensity {
  if (storedDensity === 'compact' || storedDensity === 'balanced' || storedDensity === 'expanded') {
    return storedDensity;
  }
  if (legacyCompact === '1') return 'compact';
  return 'balanced';
}


