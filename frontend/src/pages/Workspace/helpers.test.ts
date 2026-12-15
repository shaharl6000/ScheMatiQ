/**
 * Unit tests for selectedCellScope (the "Wrong, try again" selection
 * resolver), emptyCellScope (the "Fill empty cells" resolver, for contrast),
 * and diffPaginatedData (turns a re-extraction's before/after data snapshots
 * into one undoable command).
 *
 * '@/' is not mapped in this project's jest config (see websocket.test.ts),
 * so the one runtime '@/' import helpers.ts pulls in (transitively, via
 * ./constants) is registered as a virtual mock.
 */

jest.mock(
  '@/components/AdvancedSettings/AdvancedSettingsFields',
  () => ({
    observationUnitFromValue: jest.fn(),
    retrieverIsCustomized: jest.fn(),
    DEFAULT_ADVANCED_SETTINGS: {},
  }),
  { virtual: true },
);

import {
  chainDataCommittedCallbacks,
  computeSmartColumnWidth,
  consumeSchemaSpareRowForCreate,
  createEmptySchemaSpareRowState,
  dataEquals,
  dataRowFormatIds,
  diffPaginatedData,
  emptyCellScope,
  finishSchemaSpareRowCreate,
  formatSheetColHeader,
  formatWorkspaceChromeStatus,
  hasSchemaSpareRowDraft,
  nextRowDensity,
  parseStoredRowDensity,
  recordSchemaSpareRowEdit,
  rollbackSchemaSpareRowCreate,
  selectedCellScope,
  statusFromLoadSession,
  categoryAllowedKeys,
  isOffListValue,
} from './helpers';
import type { SheetColumn } from './types';
import type {
  ColumnInfo,
  DataRow,
  PaginatedData,
  ScheMatiQStatus,
  SchemaData,
  VisualizationSession,
} from '@/types';

const sheetColumns: SheetColumn[] = [
  { key: '_row_name' } as SheetColumn,
  { key: 'colA' } as SheetColumn,
  { key: 'colB' } as SheetColumn,
];

const schemaColumns: ColumnInfo[] = [
  { name: 'colA' } as ColumnInfo,
  { name: 'colB' } as ColumnInfo,
];

const dataRows = [
  { _row_name: 'row1', colA: 'filled', colB: '' },
  { _row_name: 'row2', colA: '', colB: 'filled' },
];

describe('selectedCellScope', () => {
  it('returns null for a multi-range (disjoint) selection', () => {
    const selection = [
      [0, 1, 0, 1],
      [1, 2, 1, 2],
    ];
    expect(selectedCellScope(selection, dataRows, sheetColumns, schemaColumns)).toBeNull();
  });

  it('returns the full rectangle for a single range, including already-filled cells', () => {
    const selection = [[0, 1, 1, 2]]; // rows 0-1, cols 1-2 (colA, colB)
    const scope = selectedCellScope(selection, dataRows, sheetColumns, schemaColumns);
    expect(scope).not.toBeNull();
    expect(new Set(scope!.rows)).toEqual(new Set(['row1', 'row2']));
    expect(new Set(scope!.columns)).toEqual(new Set(['colA', 'colB']));
  });

  it('excludes provenance columns like emptyCellScope does', () => {
    const selection = [[0, 0, 1, 2]]; // includes the _row_name column (index 0)
    const scope = selectedCellScope(selection, dataRows, sheetColumns, schemaColumns);
    expect(scope).not.toBeNull();
    expect(scope!.columns).not.toContain('_row_name');
  });

  it('returns null when nothing real is selected', () => {
    const selection: number[][] = [];
    expect(selectedCellScope(selection, dataRows, sheetColumns, schemaColumns)).toBeNull();
  });

  it('includes previousValue for a true single-cell selection', () => {
    const selection = [[0, 1, 0, 1]]; // row1, colA only ("filled")
    const scope = selectedCellScope(selection, dataRows, sheetColumns, schemaColumns);
    expect(scope).toEqual({ rows: ['row1'], columns: ['colA'], previousValue: 'filled' });
  });

  it('leaves previousValue undefined for a multi-cell selection', () => {
    const selection = [[0, 1, 1, 2]]; // rows 0-1, cols 1-2
    const scope = selectedCellScope(selection, dataRows, sheetColumns, schemaColumns);
    expect(scope!.previousValue).toBeUndefined();
  });
});

describe('emptyCellScope (unchanged, for contrast)', () => {
  it('skips already-filled cells within a single range', () => {
    const selection = [[0, 1, 1, 2]];
    const scope = emptyCellScope(selection, dataRows, sheetColumns, schemaColumns);
    expect(scope).not.toBeNull();
    // colA is filled on row1 and colB is filled on row2 -- only the blank
    // (row1, colB) and (row2, colA) pairs contribute.
    expect(new Set(scope!.rows)).toEqual(new Set(['row1', 'row2']));
    expect(new Set(scope!.columns)).toEqual(new Set(['colA', 'colB']));
  });
});

// Diffs a reextraction's before/after data snapshots into one undoable
// command (index.tsx's onReextractionSettled). Also exercises the raw
// (verbatim cell object) field applyCellUpdates uses to route a replay
// through restoreCell instead of updateCell, so undo/redo never stamps
// manually_edited on a value the user never typed.
describe('diffPaginatedData', () => {
  const mkData = (rows: DataRow[]): PaginatedData => ({
    rows, total_count: rows.length, page: 0, page_size: rows.length, has_more: false,
  });

  it('returns no changes for identical snapshots', () => {
    const before = mkData([{ row_name: 'r1', data: { colA: { answer: 'x', excerpts: [] } } }]);
    const after = mkData([{ row_name: 'r1', data: { colA: { answer: 'x', excerpts: [] } } }]);
    expect(diffPaginatedData(before, after)).toEqual({ updates: [], inverseUpdates: [] });
  });

  it('diffs a changed cell into one forward/inverse pair, carrying the raw cell object', () => {
    const beforeCell = { answer: 'old', excerpts: [{ text: 'grounded' }] };
    const afterCell = { answer: 'new', excerpts: [] };
    const before = mkData([{ row_name: 'r1', _source_document: 'doc1', data: { colA: beforeCell } }]);
    const after = mkData([{ row_name: 'r1', _source_document: 'doc1', data: { colA: afterCell } }]);

    const { updates, inverseUpdates } = diffPaginatedData(before, after);

    expect(updates).toEqual([
      { rowName: 'r1', sourceDocument: 'doc1', rowIndexId: undefined, column: 'colA', value: 'new', raw: afterCell },
    ]);
    expect(inverseUpdates).toEqual([
      { rowName: 'r1', sourceDocument: 'doc1', rowIndexId: undefined, column: 'colA', value: 'old', raw: beforeCell },
    ]);
  });

  it('coerces a genuinely absent cell to raw: null, not undefined', () => {
    // colA had no value at all before this reextraction filled it -- the
    // bug this guards: leaving raw undefined here made applyCellUpdates fall
    // through to updateCell (stamping manually_edited=True) instead of
    // restoreCell when undoing back to "no value".
    const before = mkData([{ row_name: 'r1', data: {} }]);
    const after = mkData([{ row_name: 'r1', data: { colA: { answer: 'filled', excerpts: [] } } }]);

    const { inverseUpdates } = diffPaginatedData(before, after);

    expect(inverseUpdates).toHaveLength(1);
    expect(inverseUpdates[0].value).toBe('');
    expect(inverseUpdates[0].raw).toBeNull();
    expect(inverseUpdates[0].raw).not.toBeUndefined();
  });

  it('matches rows by _row_index in preference to row_name', () => {
    // Two rows share a row_name; _row_index disambiguates which one changed.
    const before = mkData([
      { row_name: 'dup', _row_index: 0, data: { colA: { answer: 'a0', excerpts: [] } } },
      { row_name: 'dup', _row_index: 1, data: { colA: { answer: 'a1', excerpts: [] } } },
    ]);
    const after = mkData([
      { row_name: 'dup', _row_index: 0, data: { colA: { answer: 'a0', excerpts: [] } } },
      { row_name: 'dup', _row_index: 1, data: { colA: { answer: 'CHANGED', excerpts: [] } } },
    ]);

    const { updates } = diffPaginatedData(before, after);

    expect(updates).toHaveLength(1);
    expect(updates[0]).toMatchObject({ rowIndexId: 1, value: 'CHANGED' });
  });

  it('skips a row in `after` that has no match in `before` (a new row, not an overwrite)', () => {
    const before = mkData([{ row_name: 'r1', data: { colA: { answer: 'x', excerpts: [] } } }]);
    const after = mkData([
      { row_name: 'r1', data: { colA: { answer: 'x', excerpts: [] } } },
      { row_name: 'r2', data: { colA: { answer: 'brand new row', excerpts: [] } } },
    ]);

    expect(diffPaginatedData(before, after)).toEqual({ updates: [], inverseUpdates: [] });
  });
});

describe('schemaSpareRowState lifecycle', () => {
  it('preserves draft edits typed before name even when live grid cells were cleared by a refresh', () => {
    let state = createEmptySchemaSpareRowState();
    expect(hasSchemaSpareRowDraft(state)).toBe(false);

    state = recordSchemaSpareRowEdit(state, 'definition', 'Patient age at baseline');
    state = recordSchemaSpareRowEdit(state, 'rationale', 'Needed for subgroup analysis');
    state = recordSchemaSpareRowEdit(state, 'allowed_values', 'adult, pediatric');
    expect(hasSchemaSpareRowDraft(state)).toBe(true);

    // Simulate a background refresh having wiped the live DOM row (readLiveCell returns '')
    const consumed = consumeSchemaSpareRowForCreate(state, '  age_group  ', () => '');
    expect(consumed).not.toBeNull();
    expect(consumed!.addColumnPayload).toEqual({
      name: 'age_group',
      definition: 'Patient age at baseline',
      rationale: 'Needed for subgroup analysis',
      allowed_values: ['adult', 'pediatric'],
    });
    expect(consumed!.nextState.creatingColumnName).toBe('age_group');
    expect(hasSchemaSpareRowDraft(consumed!.nextState)).toBe(false);
  });

  it('queues follow-up edits made on the spare row while addColumn is still in flight', () => {
    let state = createEmptySchemaSpareRowState();
    const consumed = consumeSchemaSpareRowForCreate(state, 'new_col');
    expect(consumed).not.toBeNull();
    state = consumed!.nextState;

    // User tabs to definition and rationale while addColumn is still in flight
    state = recordSchemaSpareRowEdit(state, 'definition', 'Typed while in flight');
    state = recordSchemaSpareRowEdit(state, 'rationale', 'Also typed while in flight');

    const finished = finishSchemaSpareRowCreate(state);
    expect(finished.columnName).toBe('new_col');
    expect(finished.queuedEdits).toEqual({
      definition: 'Typed while in flight',
      rationale: 'Also typed while in flight',
    });
    expect(finished.nextState).toEqual(createEmptySchemaSpareRowState());
  });

  it('restores spare-row draft (including any queued edits) when addColumn fails', () => {
    let state = createEmptySchemaSpareRowState();
    state = recordSchemaSpareRowEdit(state, 'definition', 'Initial definition');
    state = recordSchemaSpareRowEdit(state, 'rationale', 'Initial rationale');
    state = recordSchemaSpareRowEdit(state, 'allowed_values', 'yes, no');

    const consumed = consumeSchemaSpareRowForCreate(state, 'outcome');
    expect(consumed).not.toBeNull();
    state = consumed!.nextState;

    // User also edited rationale while addColumn was in flight before it failed
    state = recordSchemaSpareRowEdit(state, 'rationale', 'Updated rationale while in flight');

    const rolledBack = rollbackSchemaSpareRowCreate(state, consumed!.addColumnPayload);
    expect(rolledBack.creatingColumnName).toBeNull();
    expect(rolledBack.queuedEdits).toEqual({});
    expect(rolledBack.draft).toEqual({
      definition: 'Initial definition',
      rationale: 'Updated rationale while in flight',
      allowed_values: 'yes, no',
    });
    expect(hasSchemaSpareRowDraft(rolledBack)).toBe(true);
  });
});

describe('formatWorkspaceChromeStatus', () => {
  const baseStatus: ScheMatiQStatus = {
    session_id: 's1',
    status: 'completed',
    progress: 1,
    current_step: 'Completed',
    steps_completed: 1,
    total_steps: 1,
    schema_completed: true,
    columns_discovered: 3,
  };

  const baseSchema: SchemaData = {
    query: 'q',
    schema: [{ name: 'c1', definition: 'd1' } as ColumnInfo],
  };

  it('returns "No project open" when sessionId is missing and "Loading…" while loading', () => {
    expect(
      formatWorkspaceChromeStatus({
        sessionId: undefined,
        loading: false,
        sessionMissing: true,
        status: baseStatus,
        sessionMode: 'schematiq',
        rowCount: 10,
        schema: baseSchema,
      }),
    ).toBe('No project open');

    expect(
      formatWorkspaceChromeStatus({
        sessionId: 's1',
        loading: true,
        sessionMissing: false,
        status: baseStatus,
        sessionMode: 'schematiq',
        rowCount: 10,
        schema: baseSchema,
      }),
    ).toBe('Loading…');
  });

  it('prioritizes "Project not found" when sessionMissing flips true during a silent refresh', () => {
    expect(
      formatWorkspaceChromeStatus({
        sessionId: 's1',
        loading: false,
        sessionMissing: true,
        status: baseStatus,
        sessionMode: 'schematiq',
        rowCount: 5,
        schema: baseSchema,
      }),
    ).toBe('Project not found');
  });

  it('distinguishes failed, extracting, importing, and rediscovering-schema states', () => {
    expect(
      formatWorkspaceChromeStatus({
        sessionId: 's1',
        loading: false,
        sessionMissing: false,
        status: { ...baseStatus, status: 'failed' },
        sessionMode: 'schematiq',
        rowCount: 0,
        schema: null,
      }),
    ).toBe('Extraction failed');

    expect(
      formatWorkspaceChromeStatus({
        sessionId: 's1',
        loading: false,
        sessionMissing: false,
        status: { ...baseStatus, status: 'processing' },
        sessionMode: 'schematiq',
        rowCount: 0,
        schema: null,
      }),
    ).toBe('Extracting…');

    expect(
      formatWorkspaceChromeStatus({
        sessionId: 's1',
        loading: false,
        sessionMissing: false,
        status: { ...baseStatus, status: 'processing_documents' },
        sessionMode: 'load',
        rowCount: 0,
        schema: null,
      }),
    ).toBe('Importing…');

    expect(
      formatWorkspaceChromeStatus({
        sessionId: 's1',
        loading: false,
        sessionMissing: false,
        status: { ...baseStatus, status: 'processing' },
        sessionMode: 'load',
        rowCount: 0,
        schema: null,
      }),
    ).toBe('Rediscovering schema…');
  });

  it('formats completed summaries with singular/plural counts and schema fallback', () => {
    expect(
      formatWorkspaceChromeStatus({
        sessionId: 's1',
        loading: false,
        sessionMissing: false,
        status: { ...baseStatus, columns_discovered: undefined },
        sessionMode: 'load',
        rowCount: 1,
        schema: baseSchema,
      }),
    ).toBe('Imported file · 1 row · 1 column');

    expect(
      formatWorkspaceChromeStatus({
        sessionId: 's1',
        loading: false,
        sessionMissing: false,
        status: baseStatus,
        sessionMode: 'schematiq',
        rowCount: 4,
        schema: baseSchema,
      }),
    ).toBe('Extracted from documents · 4 rows · 3 columns');
  });
});


describe('chainDataCommittedCallbacks', () => {
  const sampleData: PaginatedData = {
    rows: [{ row_name: 'r1', data: { colA: { answer: 'val', excerpts: [] } } }],
    total_count: 1,
    page: 0,
    page_size: 50,
    has_more: false,
  };

  it('returns undefined when both pending and incoming are undefined', () => {
    expect(chainDataCommittedCallbacks(undefined, undefined)).toBeUndefined();
  });

  it('returns pending when incoming is undefined', () => {
    const pending = jest.fn();
    expect(chainDataCommittedCallbacks(pending, undefined)).toBe(pending);
  });

  it('returns incoming when pending is undefined', () => {
    const incoming = jest.fn();
    expect(chainDataCommittedCallbacks(undefined, incoming)).toBe(incoming);
  });

  it('deduplicates when pending === incoming so it is invoked only once', () => {
    const same = jest.fn();
    const chained = chainDataCommittedCallbacks(same, same);
    expect(chained).toBe(same);
    chained!(sampleData);
    expect(same).toHaveBeenCalledTimes(1);
    expect(same).toHaveBeenCalledWith(sampleData);
  });

  it('invokes two distinct callbacks in order (pending, incoming) with committed PaginatedData', () => {
    const order: string[] = [];
    const pending = jest.fn((data: PaginatedData) => {
      order.push(`pending:${data.total_count}`);
    });
    const incoming = jest.fn((data: PaginatedData) => {
      order.push(`incoming:${data.total_count}`);
    });

    const chained = chainDataCommittedCallbacks(pending, incoming);
    expect(chained).toBeDefined();
    chained!(sampleData);

    expect(pending).toHaveBeenCalledTimes(1);
    expect(pending).toHaveBeenCalledWith(sampleData);
    expect(incoming).toHaveBeenCalledTimes(1);
    expect(incoming).toHaveBeenCalledWith(sampleData);
    expect(order).toEqual(['pending:1', 'incoming:1']);
  });
});

describe('dataEquals', () => {
  const emptyPage: PaginatedData = {
    rows: [],
    total_count: 0,
    page: 0,
    page_size: 500,
    has_more: false,
  };

  it('distinguishes emptyData from a zero-row page with data_missing: true', () => {
    expect(dataEquals(emptyPage, { ...emptyPage })).toBe(true);
    expect(dataEquals(emptyPage, { ...emptyPage, data_missing: false })).toBe(true);
    expect(dataEquals(emptyPage, { ...emptyPage, data_missing: true })).toBe(false);
    expect(dataEquals({ ...emptyPage, data_missing: true }, { ...emptyPage, data_missing: true })).toBe(true);
  });
});


describe('off-list values in category columns', () => {
  it('checks only category columns', () => {
    expect(categoryAllowedKeys({ allowed_values: ['district', 'appeals'], value_kind: 'category' })).not.toBeNull();
    expect(categoryAllowedKeys({ allowed_values: ['a', 'b'], value_kind: 'identifier' })).toBeNull();
    expect(categoryAllowedKeys({ allowed_values: ['a', 'b'], value_kind: 'free_text' })).toBeNull();
    expect(categoryAllowedKeys({ allowed_values: ['number'], value_kind: 'number' })).toBeNull();
    expect(categoryAllowedKeys({ allowed_values: null, value_kind: 'category' })).toBeNull();
    // Older columns without value_kind: a list of 2+ values is a category,
    // a single value is a constraint ("number", "date").
    expect(categoryAllowedKeys({ allowed_values: ['yes', 'no'] })).not.toBeNull();
    expect(categoryAllowedKeys({ allowed_values: ['date'] })).toBeNull();
  });

  it('flags values outside the list, ignoring case, spaces and end punctuation', () => {
    const keys = categoryAllowedKeys({ allowed_values: ['District', 'Appeals', 'Supreme Court'], value_kind: 'category' })!;
    expect(isOffListValue('district', keys)).toBe(false);
    expect(isOffListValue('  Supreme   court. ', keys)).toBe(false);
    expect(isOffListValue({ answer: 'Appeals', excerpts: [] }, keys)).toBe(false);
    expect(isOffListValue('Bankruptcy court', keys)).toBe(true);
    expect(isOffListValue({ answer: 'Tax court' }, keys)).toBe(true);
    expect(isOffListValue(['district', 'Claims court'], keys)).toBe(true);
  });

  it('never flags an empty cell', () => {
    const keys = categoryAllowedKeys({ allowed_values: ['yes', 'no'], value_kind: 'category' })!;
    expect(isOffListValue(null, keys)).toBe(false);
    expect(isOffListValue(undefined, keys)).toBe(false);
    expect(isOffListValue('', keys)).toBe(false);
    expect(isOffListValue({ answer: null, _confirmed_empty: true }, keys)).toBe(false);
  });
});

describe('dataRowFormatIds', () => {
  const row = (fields: Partial<DataRow>): DataRow => ({ data: {}, ...fields });

  it('keys rows by unit name and source document, independent of position', () => {
    const a = row({ row_name: 'Judge A', _source_document: 'doc1.txt' });
    const b = row({ row_name: 'Judge B', _source_document: 'doc2.txt' });
    const forward = dataRowFormatIds([a, b]);
    const reversed = dataRowFormatIds([b, a]);
    expect(forward[0]).toBe(reversed[1]);
    expect(forward[1]).toBe(reversed[0]);
  });

  it('disambiguates repeated name/document pairs', () => {
    const ids = dataRowFormatIds([
      row({ row_name: 'X', papers: ['p.txt'] }),
      row({ row_name: 'X', papers: ['p.txt'] }),
    ]);
    expect(new Set(ids).size).toBe(2);
  });

  it('falls back to _row_index when a row has no name or document', () => {
    expect(dataRowFormatIds([row({ _row_index: 7 })])).toEqual(['#7']);
  });
});

describe('formatSheetColHeader', () => {
  it('wraps a plain label in an escaped dir="auto" span', () => {
    expect(formatSheetColHeader({ key: 'k', label: 'שם <x>' })).toBe(
      '<span dir="auto">שם &lt;x&gt;</span>',
    );
  });

  it('gives a tooltip header label dir="auto"', () => {
    const html = formatSheetColHeader({ key: 'k', label: 'תאריך', headerTooltip: 'Date of ruling' });
    expect(html).toContain('<span class="workspace-col-header-label" dir="auto">תאריך</span>');
  });
});

describe('statusFromLoadSession', () => {
  it('normalizes schema_ready to processing during imported-project rediscovery extraction', () => {
    const session = {
      id: 'upload-1',
      type: 'load',
      status: 'schema_ready',
      columns: [{ name: 'colA' }, { name: 'colB' }] as ColumnInfo[],
      statistics: {
        total_rows: 10,
        total_columns: 2,
        total_documents: 10,
        completeness: 100,
        column_stats: [],
      },
      metadata: {
        source: 'upload',
        created: '2026-12-15T10:00:00Z',
        last_modified: '2026-12-15T10:05:00Z',
        processed_documents: 0,
      },
    } as VisualizationSession;

    const status = statusFromLoadSession(session);
    expect(status).not.toBeNull();
    expect(status?.status).toBe('processing');
    expect(status?.schema_completed).toBe(true);
    expect(status?.current_step).toBe('Extracting values');
    expect(status?.columns_discovered).toBe(2);
    expect(status?.total_documents).toBe(10);
    // Must not fall back to stale statistics.total_documents (10) when extraction is at 0.
    expect(status?.processed_documents).toBe(0);
  });
});

describe('computeSmartColumnWidth', () => {
  it('keeps short categorical columns compact instead of wasting 190px', () => {
    const width = computeSmartColumnWidth({
      label: 'עמדה',
      values: ['תומך', 'תומך', 'מתנגד', 'תומך'],
      hasHeaderTooltip: true,
    });
    expect(width).toBeGreaterThanOrEqual(96);
    expect(width).toBeLessThanOrEqual(130);
  });

  it('widens long prose columns up to maxWidth so they wrap into fewer lines', () => {
    const longQuote = 'א'.repeat(320);
    const width = computeSmartColumnWidth({
      label: 'קטע',
      values: [longQuote, longQuote, longQuote],
      hasHeaderTooltip: true,
    });
    expect(width).toBe(360);
  });

  it('uses P85 so a single outlier does not blow up a short column', () => {
    const values = [
      ...Array.from({ length: 19 }, () => 'מלצר'),
      'טקסט חריג וארוך מאוד שמופיע רק בשורה אחת מתוך עשרים שורות ולא צריך לנפח את כל העמודה',
    ];
    const width = computeSmartColumnWidth({
      label: 'שופט',
      values,
    });
    expect(width).toBeLessThanOrEqual(140);
  });

  it('ignores Not found placeholders when sizing empty-ish columns', () => {
    const width = computeSmartColumnWidth({
      label: 'מקורות',
      values: ['Not found', '', 'Not found', null],
      hasHeaderTooltip: true,
    });
    expect(width).toBeGreaterThanOrEqual(96);
    expect(width).toBeLessThanOrEqual(140);
  });
});

describe('row density helpers', () => {
  it('cycles compact -> balanced -> expanded -> compact', () => {
    expect(nextRowDensity('compact')).toBe('balanced');
    expect(nextRowDensity('balanced')).toBe('expanded');
    expect(nextRowDensity('expanded')).toBe('compact');
  });

  it('defaults to balanced and migrates legacy compactRows=1', () => {
    expect(parseStoredRowDensity(null, null)).toBe('balanced');
    expect(parseStoredRowDensity(null, '0')).toBe('balanced');
    expect(parseStoredRowDensity(null, '1')).toBe('compact');
    expect(parseStoredRowDensity('expanded', '1')).toBe('expanded');
    expect(parseStoredRowDensity('balanced', '1')).toBe('balanced');
  });
});
