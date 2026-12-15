// Handsontable grid for Data, Schema, and Observation Unit sheets with grounding UI.
// Parent: Workspace (index.tsx). Owns the sole registerAllModules() call.

import {
  type ComponentProps,
  type CSSProperties,
  forwardRef,
  memo,
  type MutableRefObject,
  useCallback,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from 'react';
import { createPortal } from 'react-dom';
import { useParams } from 'react-router-dom';
import { Check, Copy, X } from 'lucide-react';
import { HotTable, type HotTableClass } from '@handsontable/react';
import { registerAllModules } from 'handsontable/registry';
import 'handsontable/styles/handsontable.min.css';
import 'handsontable/styles/ht-theme-main.min.css';
import DOMPurify from 'dompurify';

import { extractDisplayValue } from '@/components/DataTable/utils/valueUtils';
import {
  buildExcerptMapping,
  resolveCellGrounding,
  type CellGrounding,
} from '@/components/DataTable/utils/excerptUtils';
import { Button } from '@/components/ui/button';
import { useToast } from '@/components/ui/use-toast';
import { observationUnitAPI, schemaAPI, schematiqAPI, CELL_BATCH_SIZE } from '@/services/api';
import type { CellBatchItem } from '@/services/api';
import type { ColumnInfo, DataRow, FigureExcerpt, PaginatedData, SchemaData, TextExcerpt } from '@/types';
import { formatColumnName } from '@/utils/formatting';
import { createFilterValueCountLabeler } from './filterValueCounts';
import type { EditCommand } from './hooks/useEditHistory';

import {
  COL_WIDTH_PROVENANCE_MAX,
  COL_WIDTH_PROVENANCE_MIN,
  EDITABLE_OBSERVATION_UNIT_FIELDS,
  SCHEMA_COLUMN_HEADER_TOOLTIPS,
  cellFormatKey,
  COMPACT_ROW_HEIGHT,
} from './constants';
import {
  SCHEMA_SPARE_ROW_FIELDS,
  computeSmartColumnWidth,
  consumeSchemaSpareRowForCreate,
  createEmptySchemaSpareRowState,
  dataRowFormatIds,
  documentDisplayName,
  emptyCellScope,
  finishSchemaSpareRowCreate,
  formatSheetColHeader,
  getCellFormatClasses,
  hasSchemaSpareRowDraft,
  isSchemaSpareRowField,
  parseAllowedValues,
  recordSchemaSpareRowEdit,
  renderObservationUnitFieldCell,
  rollbackSchemaSpareRowCreate,
  schemaColumnKeysForCols,
  selectedCellScope,
  selectedColumnIndices,
  categoryAllowedKeys,
  isOffListValue,
} from './helpers';
import type {
  CellFormatMap,
  CellUpdate,
  PendingRerunKind,
  RowDensity,
  SheetColumn,
  SheetId,
  SheetSelection,
  TableDisplayOptions,
  WrongCellScope,
} from './types';

registerAllModules();

// Cell values come from user-uploaded documents and are written through
// innerHTML, so they have to be stripped of anything executable first.
// Handsontable did this for us by calling DOMPurify internally, but v17
// deprecated that: it now warns on every render and will drop the built-in
// sanitisation entirely in v18, silently leaving the content unfiltered.
//
// Declaring the sanitizer keeps the exact same protection under our own
// dependency (dompurify is now a direct entry in package.json rather than
// something we inherit from Handsontable's tree) and survives the upgrade.
// Handsontable also routes pasted content through this, hence the `source`
// argument in its type -- both paths get the same treatment.
//
// Defined at module scope so its identity is stable; a new function on every
// render would make Handsontable re-apply settings continuously.
const sanitizeCellHtml = (content: string): string => DOMPurify.sanitize(content);

const UNGROUNDED_CELL_TOOLTIP =
  'No supporting quote found in the document. This value may come from inference or general knowledge.';
const VALUE_KIND_OPTIONS = ['category', 'identifier', 'free_text', 'number', 'date'] as const;
const OFF_LIST_CELL_TOOLTIP =
  "Not in this column's allowed values. Add it to the list in the Schema sheet, or edit the cell.";
const CONFIRMED_EMPTY_CELL_TOOLTIP =
  'The model checked the document and found no value for this cell.';

// Deterministic palette bucket (0..7) so category values always render with
// the same accessible pill tint across rows, filters, and light/dark themes.
function categoryHueBucket(raw: string): number {
  let hash = 2166136261;
  const normalized = raw.trim().toLowerCase();
  for (let i = 0; i < normalized.length; i += 1) {
    hash ^= normalized.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  return Math.abs(hash) % 8;
}

function applyCellPropertyClasses(
  td: HTMLTableCellElement,
  cellProperties?: { className?: string; readOnly?: boolean; isSearchResult?: boolean; searchResultClass?: string },
): void {
  if (!cellProperties) return;
  if (cellProperties.className) {
    for (const cls of String(cellProperties.className).split(/\s+/)) {
      if (cls) td.classList.add(cls);
    }
  }
  if (cellProperties.readOnly) {
    td.classList.add('htDimmed');
  }
  if (cellProperties.isSearchResult) {
    td.classList.add(cellProperties.searchResultClass || 'htSearchResult');
  }
}

function renderClampedTextCell(
  _instance: unknown,
  td: HTMLTableCellElement,
  _row: number,
  _col: number,
  _prop: string | number,
  value: unknown,
  cellProperties?: { className?: string; readOnly?: boolean; isSearchResult?: boolean; searchResultClass?: string },
): void {
  applyCellPropertyClasses(td, cellProperties);
  const text = value == null ? '' : String(value);
  td.textContent = '';
  if (!text) return;
  const inner = document.createElement('div');
  inner.className = 'workspace-cell-clamp';
  inner.setAttribute('dir', 'auto');
  inner.textContent = text;
  td.appendChild(inner);
}

function renderCategoryPillCell(
  _instance: unknown,
  td: HTMLTableCellElement,
  _row: number,
  _col: number,
  _prop: string | number,
  value: unknown,
  explicitBucket?: number,
  cellProperties?: { className?: string; readOnly?: boolean; isSearchResult?: boolean; searchResultClass?: string },
): void {
  applyCellPropertyClasses(td, cellProperties);
  const text = value == null ? '' : String(value).trim();
  td.textContent = '';
  if (!text) return;
  // Long prose shouldn't be wrapped in a tiny badge pill.
  if (text.length > 48) {
    const inner = document.createElement('div');
    inner.className = 'workspace-cell-clamp';
    inner.setAttribute('dir', 'auto');
    inner.textContent = text;
    td.appendChild(inner);
    return;
  }
  const bucket = explicitBucket !== undefined ? explicitBucket : categoryHueBucket(text);
  const pill = document.createElement('span');
  pill.className = 'workspace-cat-pill';
  pill.setAttribute('data-bucket', String(bucket));
  pill.setAttribute('dir', 'auto');
  pill.title = `Visual grouping color for "${text}" — identical values share a tint (not a verification status)`;
  pill.textContent = text;
  td.appendChild(pill);
}

// @handsontable/react's HotTable extends React.Component (not PureComponent) and
// unconditionally calls hotInstance.updateSettings(newGlobalSettings) on every
// componentDidUpdate. Memoizing this host boundary prevents parent callback
// churn from triggering expensive updateSettings passes when grid settings are unchanged.
const HotTableHost = memo(
  forwardRef<HotTableClass, ComponentProps<typeof HotTable>>(function HotTableHost(props, ref) {
    return <HotTable ref={ref} {...props} />;
  }),
);

// Imperative "Find in table" entry point. The grid runs the scan itself so it
// can record the term as already applied; the next view render then skips the
// re-scan in reapplySearchHighlight instead of repeating it.
export interface SheetSearchApi {
  find: (term: string) => Array<{ row: number; col: number }>;
}

export const SpreadsheetSurface = memo(function SpreadsheetSurface({
  activeSheet,
  data,
  schema,
  displayOptions,
  cellFormats,
  formatVersion,
  hotTableRef,
  searchTermRef,
  searchApiRef,
  onSelectionChange,
  onGroundingHighlight,
  onFigureGrounding,
  onRequestSourcePanel,
  onGroundingScrollRequest,
  onRefresh,
  onSchemaRefresh,
  onRefreshData,
  onOptimisticCellEdit,
  onEditFollowUp,
  onEditEnd,
  onFillEmptyCells,
  onRetryWrongCells,
  onToggleFormatShortcut,
  onUndo,
  onRedo,
  onRecordEdit,
  applyCellUpdatesRef,
  deleteColumnsRef,
  cellFormatKeyRef,
  onNewProject,
  onImportProject,
  sessionMissing,
  rowDensity = 'balanced',
  manualColumnWidths,
  onColumnResize,
  flatSortMode,
  coloredColumns,
  onInspectColumn,
  extractingColumns,
  layoutRevision,
  dataView,
}: {
  activeSheet: SheetId;
  data: PaginatedData;
  schema: SchemaData | null;
  displayOptions: TableDisplayOptions;
  cellFormats: CellFormatMap;
  formatVersion: number;
  hotTableRef: MutableRefObject<HotTableClass | null>;
  // Active "Find in table" term, owned by the workspace (which drives the
  // search). The grid re-applies it on every view render so the highlight
  // survives unrelated re-renders, and clears it on Escape (see below). `null`
  // when no search is active.
  searchTermRef?: MutableRefObject<string | null>;
  // Filled by the grid with its search entry point while it is mounted.
  searchApiRef?: MutableRefObject<SheetSearchApi | null>;
  onSelectionChange: (selection: SheetSelection) => void;
  // Reports all grounding excerpts of the newly selected data cell (or null when
  // the cell has no grounding), so the source panel can highlight them. Passed
  // as full excerpt objects (not bare strings) so a backend-computed
  // char_start/char_end -- when present -- can be used directly instead of
  // re-searching for the text client-side.
  onGroundingHighlight?: (excerpts: TextExcerpt[] | null) => void;
  // Companion to onGroundingHighlight: reports the newly selected cell's
  // figure citations (or null when it has none), so the source panel can
  // show those figure images alongside the source document. Fires alongside
  // onGroundingHighlight from the same selection handler.
  onFigureGrounding?: (figures: FigureExcerpt[] | null) => void;
  // Fires when the indicator on a grounded cell is clicked, so the source
  // panel opens (if not already) to show this cell's evidence -- the panel
  // already tracks the current selection's grounding via onGroundingHighlight/
  // onFigureGrounding above, this just guarantees it's visible.
  onRequestSourcePanel?: () => void;
  // Fires on each mouse click of a grounded data cell, so the source panel can
  // re-scroll to the highlight even when the same cell is clicked again.
  onGroundingScrollRequest?: () => void;
  onRefresh: () => void | Promise<void>;
  // Schema-only refresh (no data reload) used after a column delete so the
  // grid's data prop keeps its identity and horizontal scroll is preserved.
  onSchemaRefresh: () => void | Promise<void>;
  // Row-data-only refresh after a Data-sheet cell edit (no status/schema churn).
  onRefreshData: () => void;
  // Apply the edited values to React state immediately so the grid does not
  // revert when a background refresh re-renders before the PUT completes. Takes
  // the whole batch so a multi-cell change is one atomic state update.
  onOptimisticCellEdit: (
    edits: {
      identity: { rowName: string; sourceDocument?: string; rowIndex?: number };
      column: string;
      value: string;
    }[],
  ) => void;
  onEditFollowUp: (kind: PendingRerunKind, columns?: string[]) => void;
  onEditEnd: () => void;
  // "Fill empty cells": re-run extraction scoped to just the blank cells
  // covered by the current selection (unit row names + schema column keys),
  // without touching cells that already hold a value. Optional so the menu
  // item can still render (disabled when there's nothing blank to fill)
  // wherever this component is used without wiring the handler.
  onFillEmptyCells?: (scope: { rows: string[]; columns: string[] }) => void;
  // "Wrong, try again": re-run extraction for every cell covered by the
  // current selection, filled or not, with a "you got this wrong" note (plus
  // the flagged cell's previous value, when the selection is exactly one
  // cell) added to the prompt for that call. Unlike onFillEmptyCells this
  // always overwrites, so it's only offered for a single contiguous
  // selection range (see selectedCellScope) to avoid touching cells the
  // user didn't actually select. Optional for the same reason as above.
  onRetryWrongCells?: (scope: WrongCellScope) => void;
  // Toggle a text format (bold/italic/underline) on the current selection,
  // invoked by the Ctrl/Cmd+B/I/U keyboard shortcuts registered below.
  onToggleFormatShortcut?: (key: 'bold' | 'italic' | 'underline') => void;
  // Reverse / re-apply the last reversible edit (Ctrl/Cmd+Z, Ctrl/Cmd+Y or
  // Ctrl/Cmd+Shift+Z), wired to the workspace undo/redo stack. Native
  // Handsontable undo is disabled (undo={false}) because it only tracks in-grid
  // changes and its stack is cleared whenever the controlled data prop reloads.
  onUndo?: () => void;
  onRedo?: () => void;
  // Record an undoable command after a cell-value edit is applied.
  onRecordEdit?: (command: EditCommand) => void;
  // Handed the same batched-cell-write pipeline manual edits use
  // (optimistic patch + persist + refresh), so a bulk server-side rewrite
  // (re-extraction, fill-empty-cells) can be undone/redone through it too.
  applyCellUpdatesRef?: MutableRefObject<((updates: CellUpdate[]) => void) | null>;
  // Filled with a resolver from a visual (selection) cell to its stable
  // cell-format key, so the parent formats the cell the user sees even when
  // the grid is sorted or filtered.
  cellFormatKeyRef?: MutableRefObject<((visualRow: number, visualCol: number) => string | null) | null>;
  // Filled with deleteSchemaColumns so deletes started outside the grid (the
  // Column Inspector) get the same undo/redo snapshot and double-fire guard as
  // the context menu and Schema sheet, instead of a bare API call.
  deleteColumnsRef?: MutableRefObject<((names: string[]) => void) | null>;
  // Empty-state actions. Closing the New Project dialog previously left the
  // workbook as a dead end whose only way forward was the File menu, which is
  // itself unreachable on narrow viewports.
  onNewProject?: () => void;
  onImportProject?: () => void;
  // Fixed row height instead of measured. AutoRowSize keeps a stable per-row
  // height so rows do not drift while scrolling horizontally, but it sizes each
  // row to its tallest cell across all columns, which on wide schemas left ~5
  // of 194 rows on screen. Uniform heights avoid the drift the same way.
  // Session id is present in the URL but the backend cannot resolve it.
  sessionMissing?: boolean;
  rowDensity?: RowDensity;
  manualColumnWidths?: Record<string, number>;
  onColumnResize?: (columnKey: string, width: number) => void;
  // When true, disables visual cell merging on the Data sheet so Handsontable
  // column sorting works safely even when documents/units span multiple rows.
  flatSortMode?: boolean;
  // Columns explicitly opted into value-grouping pill colors via the toolbar
  // paintbrush control. Empty by default so colors never clutter the grid unasked.
  coloredColumns?: Set<string>;
  // Opens the slide-over Column Inspector drawer for the given schema column.
  onInspectColumn?: (columnName: string) => void;
  // Column canonical names currently being extracted/filled (shows shimmer).
  extractingColumns?: Set<string>;
  layoutRevision: string;
  // Current Data-sheet grouping. Drives the visual cell-merge of the leftmost
  // grouping column: 'by_unit' merges unit_name, 'by_document' merges the
  // Source Document column. Ignored on non-data sheets.
  dataView: 'by_unit' | 'by_document';
}) {
  const { sessionId } = useParams();
  const { toast } = useToast();
  const gridContainerRef = useRef<HTMLDivElement | null>(null);
  // Track the grid container as state (not just a ref) so the measurement
  // effect below re-runs the moment the real element mounts. On the
  // project-creation flow the surface first renders a placeholder (no session,
  // no ref) and only attaches the measured element once a session arrives;
  // a plain ref would not re-trigger the effect, leaving the grid stuck at its
  // 320px fallback width until a tab switch forces a remount.
  const [gridContainerEl, setGridContainerEl] = useState<HTMLDivElement | null>(null);
  const setGridContainerRef = useCallback((node: HTMLDivElement | null) => {
    gridContainerRef.current = node;
    setGridContainerEl(node);
  }, []);
  const lastGridSizeRef = useRef({ width: 0, height: 0 });
  const [gridSize, setGridSize] = useState({ width: 0, height: 0 });

  const applyGridSize = useCallback((width: number, height: number) => {
    const nextWidth = Math.max(320, Math.floor(width));
    const nextHeight = Math.max(260, Math.floor(height));
    if (nextWidth < 1 || nextHeight < 1) return;
    lastGridSizeRef.current = { width: nextWidth, height: nextHeight };
    setGridSize((current) => (
      current.width === nextWidth && current.height === nextHeight
        ? current
        : { width: nextWidth, height: nextHeight }
    ));
  }, []);

  const measureGrid = useCallback(() => {
    const element = gridContainerRef.current;
    if (!element) return;
    const rect = element.getBoundingClientRect();
    applyGridSize(rect.width, rect.height);
  }, [applyGridSize]);

  const syncHotTableDimensions = useCallback(() => {
    const element = gridContainerRef.current;
    const hot = hotTableRef.current?.hotInstance;
    if (!element || !hot) return;

    const rect = element.getBoundingClientRect();
    const width = Math.max(320, Math.floor(rect.width));
    const height = Math.max(260, Math.floor(rect.height));
    if (width < 1 || height < 1) return;

    hot.updateSettings({ width, height });
    hot.refreshDimensions();
    applyGridSize(width, height);
  }, [applyGridSize, hotTableRef]);

  // Keep the column headers lined up with their columns at the right end of the
  // horizontal scroll range.
  //
  // Handsontable draws the headers in a separate overlay table (.ht_clone_top)
  // and mirrors the master table's scroll position onto it with a plain
  // `headerHolder.scrollLeft = master.scrollLeft` assignment
  // (Overlays.syncScrollPositions). The browser clamps that assignment to the
  // overlay's own maximum scrollLeft, and the overlay sizes its viewport itself
  // in TopOverlay.adjustRootElementSize as
  // `min(workspaceWidth - (hasVerticalScroll() ? scrollbarWidth : 0), rootScrollWidth)`.
  // When that vertical-scroll check disagrees with the master's real viewport the
  // overlay viewport ends up one scrollbar wider than the master's, so it runs out
  // of scroll range one scrollbar early: alignment is exact everywhere until the
  // last ~15px of the range, and once scrolled fully right every header sits
  // ~15px to the right of the column it belongs to.
  //
  // Give the overlay the same maximum by extending its hider (the scrollable
  // content) by exactly that overhang, then re-apply the master's scroll
  // position. Both numbers are recomputed from the live DOM on every call, so
  // this is a no-op whenever Handsontable sizes the overlay correctly (overhang
  // 0 means the target width is the width Handsontable itself assigns).
  //
  // The row-header numbers (.ht_clone_inline_start) have the exact vertical
  // twin of this bug. InlineStartOverlay.adjustRootElementSize sizes that
  // overlay's viewport height as
  // `min(workspaceHeight - (hasHorizontalScroll() ? scrollbarWidth : 0), rootScrollHeight)`,
  // so when the horizontal-scroll check disagrees with the master's real
  // viewport the row-header overlay ends up one scrollbar taller and runs out
  // of vertical scroll range one scrollbar early: once scrolled to the bottom,
  // every row number sits ~15px above the row it labels (its baseline no longer
  // matches the adjacent cell content). The same hider-extend + scroll re-apply,
  // on the height axis and driven by afterScrollVertically, realigns it.
  const syncHeaderOverlayScroll = useCallback(() => {
    const root = hotTableRef.current?.hotInstance?.rootElement;
    if (!root) return;

    const masterHolder = root.querySelector<HTMLElement>('.ht_master .wtHolder');
    const masterHider = root.querySelector<HTMLElement>('.ht_master .wtHider');
    if (!masterHolder || !masterHider) return;

    // Top overlay (column headers) -- horizontal axis.
    const headerHolder = root.querySelector<HTMLElement>('.ht_clone_top .wtHolder');
    const headerHider = root.querySelector<HTMLElement>('.ht_clone_top .wtHider');
    if (headerHolder && headerHider) {
      const overhang = Math.max(0, headerHolder.clientWidth - masterHolder.clientWidth);
      const targetHiderWidth = masterHider.offsetWidth + overhang;
      if (Math.abs(headerHider.offsetWidth - targetHiderWidth) >= 1) {
        headerHider.style.width = `${targetHiderWidth}px`;
      }
      if (headerHolder.scrollLeft !== masterHolder.scrollLeft) {
        headerHolder.scrollLeft = masterHolder.scrollLeft;
      }
    }

    // Inline-start overlay (row-header numbers) -- vertical axis.
    const rowHeaderHolder = root.querySelector<HTMLElement>('.ht_clone_inline_start .wtHolder');
    const rowHeaderHider = root.querySelector<HTMLElement>('.ht_clone_inline_start .wtHider');
    if (rowHeaderHolder && rowHeaderHider) {
      const overhang = Math.max(0, rowHeaderHolder.clientHeight - masterHolder.clientHeight);
      const targetHiderHeight = masterHider.offsetHeight + overhang;
      if (Math.abs(rowHeaderHider.offsetHeight - targetHiderHeight) >= 1) {
        rowHeaderHider.style.height = `${targetHiderHeight}px`;
      }
      if (rowHeaderHolder.scrollTop !== masterHolder.scrollTop) {
        rowHeaderHolder.scrollTop = masterHolder.scrollTop;
      }
    }
  }, [hotTableRef]);

  // Re-align after every commit, not just after Handsontable's own hooks.
  //
  // @handsontable/react pushes every prop through hot.updateSettings() in
  // componentDidUpdate (inline callback props change identity on each render,
  // so any re-render of this component counts: selecting a cell, clicking a
  // column's dropdown button, opening its filter-by-value list). updateSettings
  // calls render() -- which fires afterViewRender, so the sync above runs --
  // and THEN calls wtOverlays.adjustElementsSize() (core.mjs, end of
  // updateSettings). That second step resets the header overlay's hider to the
  // master hider's width, the browser clamps the overlay's scrollLeft to the
  // shorter range, and no hook fires afterwards. Scrolled fully right, the
  // headers slide ~15px right of their columns again.
  //
  // The child's componentDidUpdate runs before this parent layout effect in
  // the same commit, so this lands on Handsontable's final sizes and before
  // paint (no visible jump). The sync is a no-op when already aligned.
  useLayoutEffect(() => {
    syncHeaderOverlayScroll();
  });

  useLayoutEffect(() => {
    const element = gridContainerEl;
    if (!element) return undefined;

    lastGridSizeRef.current = { width: 0, height: 0 };
    measureGrid();

    const raf = window.requestAnimationFrame(() => {
      measureGrid();
      window.requestAnimationFrame(measureGrid);
    });
    const retryTimer = window.setTimeout(measureGrid, 120);

    const observedTargets = new Set<Element>([element]);
    if (element.parentElement) {
      observedTargets.add(element.parentElement);
    }

    let observer: ResizeObserver | undefined;
    if (typeof ResizeObserver !== 'undefined') {
      observer = new ResizeObserver(() => {
        window.requestAnimationFrame(measureGrid);
      });
      observedTargets.forEach((target) => observer?.observe(target));
    }

    window.addEventListener('resize', measureGrid);
    return () => {
      window.cancelAnimationFrame(raf);
      window.clearTimeout(retryTimer);
      observer?.disconnect();
      window.removeEventListener('resize', measureGrid);
    };
  }, [activeSheet, layoutRevision, measureGrid, gridContainerEl]);

  useEffect(() => {
    syncHotTableDimensions();
    // updateSettings({ width, height }) ends with the same overlay re-size
    // that undoes the header alignment (see the layout effect above).
    syncHeaderOverlayScroll();
  }, [gridSize, syncHotTableDimensions, syncHeaderOverlayScroll]);

  // Hover/focus help for Handsontable column-header info icons.
  //
  // Handsontable renders headers as raw HTML inside scroll containers that clip
  // overflow for virtualization, and it has no React tree we can mount a tooltip
  // component into. A CSS ::after tooltip therefore gets cut off (and overflows
  // the viewport on the rightmost column), and a native `title` has an
  // uncontrollable delay. Instead we keep one tooltip element on document.body
  // and position it with JS: it escapes every clipping context, appears
  // instantly, and stays inside the viewport for any column. One element plus
  // delegated listeners means no per-render cost and it survives table remounts.
  useEffect(() => {
    // Header info icons, plus data cells kept without a supporting excerpt
    // (td.cell-ungrounded, set in cellsCallback), which explain their marker.
    const INFO_SELECTOR = '.workspace-hot .workspace-col-header-info, .workspace-hot td.cell-ungrounded, .workspace-hot td.cell-off-list, .workspace-hot td.cell-confirmed-empty';
    const tooltip = document.createElement('div');
    tooltip.className = 'workspace-hot-tooltip';
    tooltip.setAttribute('role', 'tooltip');
    tooltip.style.display = 'none';
    document.body.appendChild(tooltip);

    let activeIcon: HTMLElement | null = null;

    const place = (icon: HTMLElement) => {
      const margin = 8;
      const gap = 6;
      const anchor = icon.getBoundingClientRect();
      const tip = tooltip.getBoundingClientRect();

      let top = anchor.bottom + gap;
      if (top + tip.height > window.innerHeight - margin) {
        top = anchor.top - tip.height - gap; // flip above
      }
      top = Math.max(margin, Math.min(top, window.innerHeight - margin - tip.height));

      let left = anchor.left;
      if (left + tip.width > window.innerWidth - margin) {
        left = window.innerWidth - margin - tip.width; // clamp to right edge
      }
      left = Math.max(margin, left);

      tooltip.style.top = `${Math.round(top)}px`;
      tooltip.style.left = `${Math.round(left)}px`;
    };

    const show = (icon: HTMLElement) => {
      const text = icon.getAttribute('data-tooltip')
        ?? (icon.matches('td.cell-ungrounded') ? UNGROUNDED_CELL_TOOLTIP : null)
        ?? (icon.matches('td.cell-off-list') ? OFF_LIST_CELL_TOOLTIP : null)
        ?? (icon.matches('td.cell-confirmed-empty') ? CONFIRMED_EMPTY_CELL_TOOLTIP : null);
      if (!text) return;
      activeIcon = icon;
      tooltip.textContent = text;
      tooltip.style.display = 'block';
      place(icon); // measure after content + display so dimensions are real
    };

    const hide = () => {
      activeIcon = null;
      tooltip.style.display = 'none';
    };

    const resolveIcon = (event: Event): HTMLElement | null => {
      const target = event.target as HTMLElement | null;
      return (target?.closest?.(INFO_SELECTOR) as HTMLElement | null) ?? null;
    };

    const onOver = (event: Event) => {
      const icon = resolveIcon(event);
      if (icon && icon !== activeIcon) show(icon);
    };
    const onOut = (event: Event) => {
      if (!activeIcon) return;
      const related = (event as MouseEvent).relatedTarget as Node | null;
      if (related && activeIcon.contains(related)) return; // moved onto child svg
      hide();
    };
    const onFocusIn = (event: Event) => {
      const icon = resolveIcon(event);
      if (icon) show(icon);
    };
    const dismiss = () => {
      if (activeIcon) hide();
    };

    document.addEventListener('mouseover', onOver, true);
    document.addEventListener('mouseout', onOut, true);
    document.addEventListener('focusin', onFocusIn, true);
    document.addEventListener('focusout', dismiss, true);
    // Any scroll (the grid scrolls internally) or resize moves the anchor, so
    // drop the tooltip rather than let it drift.
    window.addEventListener('scroll', dismiss, true);
    window.addEventListener('resize', dismiss);

    return () => {
      document.removeEventListener('mouseover', onOver, true);
      document.removeEventListener('mouseout', onOut, true);
      document.removeEventListener('focusin', onFocusIn, true);
      document.removeEventListener('focusout', dismiss, true);
      window.removeEventListener('scroll', dismiss, true);
      window.removeEventListener('resize', dismiss);
      tooltip.remove();
    };
  }, []);

  const schemaColumns = useMemo(() => {
    const cols = (schema?.schema || []) as Array<ColumnInfo & { allowed_values?: string[] }>;
    return cols;
  }, [schema]);

  // Display-only label for a canonical column name. The canonical `name` stays
  // the identity used for every edit/delete/API payload; this only affects what
  // the user sees in the Schema sheet's name cell and the Data tab headers.
  const columnDisplayLabel = useCallback(
    (name: string): string => {
      const col = schemaColumns.find((c) => c.name === name);
      return col?.display_name || formatColumnName(name);
    },
    [schemaColumns]
  );

  const dataColumnNames = useMemo(() => {
    // The schema is the source of truth for which columns the Data tab shows.
    // We intentionally do NOT union in keys from data.rows: a schema edit
    // (rename/delete) sets reprocess=false, so the stored row data keeps the
    // old keys until a re-extract reconciles them. Unioning those keys back in
    // made deleted/renamed columns linger in the Data tab.
    const names = new Set<string>();
    schemaColumns.forEach((column) => names.add(column.name));
    return Array.from(names);
  }, [schemaColumns]);

  const dataRows = useMemo(() => {
    return data.rows.map((row) => {
      const sheetRow: Record<string, string> = {
        _row_name: row.row_name || row._unit_name || '',
        // Provenance: the source document this row was extracted from. Falls back
        // to the parent document or the first referenced paper. File name only.
        _source_document: documentDisplayName(
          row._source_document || row._parent_document || row.papers?.[0],
        ),
      };
      // Include every extracted value on the row, not just the current schema
      // columns, so this array keeps a STABLE reference when a column is
      // added/removed — the `columns` prop selects what to show. If this array
      // were rebuilt on a column change, the `data` prop would change identity
      // and Handsontable would reload the data (which resets horizontal scroll).
      const rowData = row.data || {};
      for (const key of Object.keys(rowData)) {
        sheetRow[key] = extractDisplayValue(rowData[key]);
      }
      return sheetRow;
    });
  }, [data.rows]);

  const dataGrounding = useMemo(() => {
    const mapping = buildExcerptMapping(data.rows);
    return data.rows.map((row) => {
      const perColumn: Record<string, CellGrounding> = {};
      dataColumnNames.forEach((canonical) => {
        const grounding = resolveCellGrounding(row, canonical, mapping);
        if (grounding && grounding.excerpts.length > 0) {
          perColumn[canonical] = grounding;
        }
      });
      return perColumn;
    });
  }, [data.rows, dataColumnNames]);

  // Per-cell "confirmed empty" flags: the model looked and explicitly found
  // nothing (vs. a cell that was never extracted). Both display blank, so this
  // is a separate lookup from dataRows (whose flattened string values lose the
  // marker) -- same physical-row indexing as dataGrounding above.
  const dataConfirmedEmpty = useMemo(() => {
    return data.rows.map((row) => {
      const perColumn: Record<string, boolean> = {};
      const rowData = row.data || {};
      for (const key of Object.keys(rowData)) {
        const value = rowData[key] as { _confirmed_empty?: boolean } | undefined;
        if (value && typeof value === 'object' && value._confirmed_empty) {
          perColumn[key] = true;
        }
      }
      return perColumn;
    });
  }, [data.rows]);

  // Per-cell "ungrounded" flags: a value the model gave without any supporting
  // excerpt in the document. Same lookup shape as dataConfirmedEmpty.
  const dataUngrounded = useMemo(() => {
    return data.rows.map((row) => {
      const perColumn: Record<string, boolean> = {};
      const rowData = row.data || {};
      for (const key of Object.keys(rowData)) {
        const value = rowData[key] as { _ungrounded?: boolean } | undefined;
        if (value && typeof value === 'object' && value._ungrounded) {
          perColumn[key] = true;
        }
      }
      return perColumn;
    });
  }, [data.rows]);

  // Per-cell "off-list" flags: a value in a category column that is not in the
  // column's allowed_values. With #548 extraction keeps such answers instead of
  // forcing them into the list, so they are shown for review here.
  const dataOffList = useMemo(() => {
    const allowedByColumn = new Map<string, Set<string>>();
    for (const column of schemaColumns) {
      const keys = categoryAllowedKeys(column);
      if (keys) allowedByColumn.set(column.name, keys);
    }
    return data.rows.map((row) => {
      const perColumn: Record<string, boolean> = {};
      if (allowedByColumn.size === 0) return perColumn;
      const rowData = row.data || {};
      allowedByColumn.forEach((keys, name) => {
        if (isOffListValue(rowData[name], keys)) perColumn[name] = true;
      });
      return perColumn;
    });
  }, [data.rows, schemaColumns]);

  // Per-cell "human edited" flags: values explicitly edited by a user.
  const dataHumanEdited = useMemo(() => {
    return data.rows.map((row) => {
      const perColumn: Record<string, boolean> = {};
      const rowData = row.data || {};
      for (const key of Object.keys(rowData)) {
        const value = rowData[key] as { manually_edited?: boolean } | undefined;
        if (value && typeof value === 'object' && value.manually_edited) {
          perColumn[key] = true;
        }
      }
      return perColumn;
    });
  }, [data.rows]);

  // Per-column health stats for the 3px quality bar rendered inside Data column
  // headers via afterGetColHeader (stored in a ref so `colHeaders` never rebuilds
  // when rows append).
  const colHealthMap = useMemo(() => {
    const map = new Map<string, { groundedPct: number; ungroundedPct: number; filledPct: number; total: number }>();
    const total = data.rows.length;
    if (activeSheet !== 'data' || total === 0) return map;
    for (const col of dataColumnNames) {
      let grounded = 0;
      let ungrounded = 0;
      let filled = 0;
      for (let i = 0; i < total; i += 1) {
        const val = dataRows[i]?.[col];
        if (val && val.trim() !== '') {
          filled += 1;
          if (dataUngrounded[i]?.[col]) ungrounded += 1;
          else if (dataGrounding[i]?.[col]) grounded += 1;
        }
      }
      map.set(col, {
        groundedPct: Math.round((grounded / total) * 100),
        ungroundedPct: Math.round((ungrounded / total) * 100),
        filledPct: Math.round((filled / total) * 100),
        total,
      });
    }
    return map;
  }, [activeSheet, data.rows.length, dataColumnNames, dataGrounding, dataRows, dataUngrounded]);
  const colHealthRef = useRef(colHealthMap);
  colHealthRef.current = colHealthMap;

  // Deterministic per-column sequential palette index (0..7) so every colored
  // column starts from the same ordered palette: a 2-value column always uses
  // buckets 0 & 1, a 3-value column uses 0, 1 & 2, etc., with zero hash collisions
  // up to 8 distinct values. Stored in a ref so the cell renderer stays stable.
  const colValueBucketMap = useMemo(() => {
    const outer = new Map<string, Map<string, number>>();
    if (activeSheet !== 'data' || !coloredColumns || coloredColumns.size === 0) return outer;
    for (const col of dataColumnNames) {
      if (!coloredColumns.has(col)) continue;
      const colMeta = schemaColumns.find((c) => c.name === col);
      const valueToBucket = new Map<string, number>();
      let nextIdx = 0;
      const assign = (raw: string) => {
        const trimmed = raw.trim();
        if (!trimmed || trimmed.length > 48) return;
        const norm = trimmed.toLowerCase();
        if (!valueToBucket.has(norm)) {
          valueToBucket.set(norm, nextIdx % 8);
          nextIdx += 1;
        }
      };
      // Honor declared allowed_values order first so schema-defined categories
      // keep a stable color order regardless of which values appear in rows.
      if (Array.isArray(colMeta?.allowed_values)) {
        for (const allowed of colMeta.allowed_values) {
          if (allowed != null) assign(String(allowed));
        }
      }
      // Collect remaining observed values in sorted order so row sorting never
      // shifts colors.
      const observed = new Set<string>();
      for (let i = 0; i < dataRows.length; i += 1) {
        const val = dataRows[i]?.[col];
        if (val != null) {
          const trimmed = String(val).trim();
          if (trimmed && trimmed.length <= 48 && !valueToBucket.has(trimmed.toLowerCase())) {
            observed.add(trimmed);
          }
        }
      }
      Array.from(observed)
        .sort((a, b) => a.localeCompare(b, undefined, { sensitivity: 'base' }))
        .forEach(assign);
      outer.set(col, valueToBucket);
    }
    return outer;
  }, [activeSheet, coloredColumns, dataColumnNames, dataRows, schemaColumns]);
  const colValueBucketRef = useRef(colValueBucketMap);
  colValueBucketRef.current = colValueBucketMap;

  const renderCategoryPill = useCallback(
    (
      instance: unknown,
      td: HTMLTableCellElement,
      row: number,
      col: number,
      prop: string | number,
      value: unknown,
      cellProperties?: { className?: string; readOnly?: boolean; isSearchResult?: boolean; searchResultClass?: string },
    ): void => {
      const text = value == null ? '' : String(value).trim();
      const colKey = typeof prop === 'string' ? prop : String(prop);
      const bucket = colValueBucketRef.current.get(colKey)?.get(text.toLowerCase());
      renderCategoryPillCell(instance, td, row, col, prop, value, bucket, cellProperties);
    },
    [],
  );

  const semanticGrid = true;
  const semanticGridRef = useRef(true);
  const inspectColumnRef = useRef(onInspectColumn);
  inspectColumnRef.current = onInspectColumn;

  // --- Grouped cell merging (By Unit / By Document) ------------------------
  // Mirror the classic flow's grouped views: the leftmost grouping column
  // visually merges consecutive rows that share the same value, with a small
  // count badge on the group's first (top) row.
  //   By Unit      -> group unit_name (col 0); badge "N documents"
  //   By Document  -> group Source Document (col 1); badge "N observations"
  // The parent pre-orders the rows so each group's rows are contiguous, so the
  // merge runs are simple consecutive equal-value spans. All grouping logic is
  // scoped to the Data sheet; other sheets render flat.
  // The grouping (aggregation) column is always rendered leftmost so the user
  // always sees what they're grouping on in the first column: By Unit puts
  // unit_name first, By Document puts the Source Document first.
  const groupColIndex = 0;
  const groupColKey = dataView === 'by_unit' ? '_row_name' : '_source_document';
  const groupBadgeNoun = dataView === 'by_unit' ? 'documents' : 'observations';

  // One normalized group key per data row, in displayed (physical) order. The
  // renderer and merge builder both index this by physical row, so they stay
  // in sync with each other and survive column filtering (which only changes
  // the visual<->physical mapping, not this array).
  //
  // Derived from the raw `data.rows` prop rather than `dataRows` (the sheet
  // rows handed to Handsontable) on purpose: Handsontable's mergeCells plugin
  // writes back into its bound source data, blanking the grouping column on
  // every row it covers with a merge. `dataRows` is that same bound array, so
  // reading it here would pick up those blanks — correct right after the
  // first merge, but wrong on every subsequent recompute (e.g. leaving the
  // Data sheet and coming back), since by then the covered rows' values have
  // already been zeroed out and no longer match their group's key.
  const groupKeys = useMemo<string[]>(() => {
    if (activeSheet !== 'data') return [];
    return data.rows.map((row) => {
      const raw = groupColKey === '_row_name'
        ? (row.row_name || row._unit_name || '')
        : documentDisplayName(row._source_document || row._parent_document || row.papers?.[0]);
      return String(raw ?? '').trim().toLowerCase();
    });
  }, [activeSheet, data.rows, groupColKey]);

  // Whether the current grouped view actually has any group spanning more
  // than one row (i.e. a merge will be drawn). Handsontable's mergeCells
  // plugin is not compatible with columnSorting: sorting while a merge is
  // active reads already-blanked cells as sort keys, scrambles the row order,
  // and applies the resulting (wrong) merge ranges — corrupting the grouping
  // column's values on unrelated rows. See handsontable/handsontable#7509.
  // Since sorting would also scatter a group's rows apart even if that bug
  // didn't exist, the two features are mutually exclusive here: sorting is
  // only offered when there's nothing merged to break.
  const hasMultiRowGroup = useMemo<boolean>(
    () => groupKeys.some((key, i) => i > 0 && key !== '' && key === groupKeys[i - 1]),
    [groupKeys],
  );

  // Resolve the group key shown at a given *visual* row (accounting for sort).
  // Reads from a ref so `renderGroupCell` (and thus `sheetColumns` / `columns`)
  // keeps a stable identity when only row data is appended or updated.
  const groupKeysRef = useRef<string[]>([]);
  groupKeysRef.current = groupKeys;
  const groupKeyAtVisual = useCallback(
    (hot: any, visualRow: number): string => {
      const phys = typeof hot?.toPhysicalRow === 'function' ? hot.toPhysicalRow(visualRow) : visualRow;
      if (phys == null || phys < 0) return '';
      return groupKeysRef.current[phys] ?? '';
    },
    [],
  );

  // Recompute and apply merge ranges from the *current* visual order. Driven
  // imperatively (not via a HotTable prop) so unrelated settings updates — e.g.
  // width/height on resize — never clobber the merges; updateSettings only
  // touches the keys it is given.
  const applyGroupMerges = useCallback(() => {
    const hot = hotTableRef.current?.hotInstance;
    if (!hot) return;
    if (activeSheet !== 'data' || groupKeys.length === 0 || flatSortMode) {
      try { hot.updateSettings({ mergeCells: false }); } catch { /* plugin may be mid-teardown */ }
      return;
    }
    const rowCount = hot.countRows();
    const ranges: { row: number; col: number; rowspan: number; colspan: number }[] = [];
    let start = 0;
    while (start < rowCount) {
      const key = groupKeyAtVisual(hot, start);
      let end = start + 1;
      if (key) {
        while (end < rowCount && groupKeyAtVisual(hot, end) === key) end++;
      }
      if (end - start > 1) {
        ranges.push({ row: start, col: groupColIndex, rowspan: end - start, colspan: 1 });
      }
      start = end;
    }
    try {
      hot.updateSettings({ mergeCells: ranges.length ? ranges : true });
    } catch { /* plugin may be mid-teardown */ }
  }, [activeSheet, flatSortMode, groupColIndex, groupKeyAtVisual, groupKeys.length, hotTableRef]);

  // Keep the column filter alive across React re-renders.
  //
  // The @handsontable/react (v16) wrapper re-pushes every non-init-only prop
  // through updateSettings on every re-render. updateSettings with a `filters`
  // key re-initializes the filters plugin, wiping the active filter -- both the
  // trimmed rows AND the "Filter by value" list, which then collapses to only
  // the currently-visible values so excluded ones can never be re-selected. Any
  // unrelated re-render (selection, grounding, toast, refresh poll) triggers it,
  // so a filter set from the dropdown appears to do nothing / cannot be undone.
  //
  // `filters`/`dropdownMenu` must stay declared as props so they are enabled at
  // construction (enabling them later via updateSettings leaves the value
  // component half-initialized). Instead we register them as init-only after the
  // instance mounts: the wrapper reads `_initOnlySettings` from getSettings() and
  // skips re-pushing any init-only prop whose value is unchanged, so the plugin
  // is configured once and never torn down on subsequent renders. The list is
  // wrapper-facing metadata that Handsontable's core never reads at runtime.
  //
  // This re-push is inherent to the wrapper's update model, not a quirk of the
  // pinned version: the newer functional @handsontable/react-wrapper (17.x,
  // which would also align the current wrapper/core version skew) uses the
  // identical update path -- same shouldSkipProp / `_initOnlySettings` check,
  // re-pushing every non-init-only prop through updateSettings on each render
  // (verified against its published source). Migrating to it would therefore
  // remove neither this init-only workaround nor the analogous transient-state
  // re-applies the same behaviour forces elsewhere; it is not a fix for this.
  // Latest-value ref so the shortcut callback (registered once at afterInit) is
  // never stale, without re-registering on every render. Mirrors menuActionsRef.
  const formatShortcutRef = useRef(onToggleFormatShortcut);
  formatShortcutRef.current = onToggleFormatShortcut;
  const undoRef = useRef(onUndo);
  undoRef.current = onUndo;
  const redoRef = useRef(onRedo);
  redoRef.current = onRedo;
  const fillEmptyCellsRef = useRef(onFillEmptyCells);
  fillEmptyCellsRef.current = onFillEmptyCells;
  const retryWrongCellsRef = useRef(onRetryWrongCells);
  retryWrongCellsRef.current = onRetryWrongCells;

  // Register Ctrl/Cmd+B/I/U through Handsontable's built-in ShortcutManager
  // rather than a hand-rolled keydown handler. The shortcuts live in the 'grid'
  // context, so they fire only when the grid is focused and NOT while a cell
  // editor is open (typing "b" into a cell must not bold it). Ctrl+B/I/U are not
  // Handsontable defaults, so this adds no conflict with copy/undo/select-all.
  // Registered per instance; the grid remounts on sheet/view changes, giving
  // each instance its own fresh context (no accumulation).
  //
  // Registration is driven by the effect below rather than by `afterInit`.
  // `afterInit` runs from inside Handsontable's constructor, before
  // @handsontable/react has assigned `hotInstance` onto the ref, so reading the
  // ref there yields undefined and the registration silently no-ops -- which is
  // why Ctrl/Cmd+B/I/U stopped firing while Handsontable's own grid shortcuts
  // (arrows, Ctrl+A) kept working. The other afterInit callees survived this
  // because they are also invoked from later hooks and effects; this one had
  // afterInit as its only caller.
  const registerFormatShortcuts = useCallback((instance?: HotTableClass['hotInstance']) => {
    const hot = instance ?? hotTableRef.current?.hotInstance;
    if (!hot) return;
    try {
      const context = hot.getShortcutManager().getContext('grid');
      if (!context) return;
      const bindings: [string, 'bold' | 'italic' | 'underline'][] = [
        ['b', 'bold'],
        ['i', 'italic'],
        ['u', 'underline'],
      ];
      for (const [letter, format] of bindings) {
        context.addShortcut({
          keys: [['control', letter], ['meta', letter]],
          callback: () => { formatShortcutRef.current?.(format); },
          preventDefault: true,
          stopPropagation: true,
          group: 'schematiq:formatting',
        });
      }
      // Undo/redo drive the workspace edit-history stack (formats + cell-value
      // edits). Live in the 'grid' context, so they do not fire while a cell
      // editor is open, leaving the editor's own text undo intact. Native HT
      // undo/redo is disabled (undo={false}) to avoid a double handler.
      context.addShortcut({
        keys: [['control', 'z'], ['meta', 'z']],
        callback: () => { undoRef.current?.(); },
        preventDefault: true,
        stopPropagation: true,
        group: 'schematiq:formatting',
      });
      context.addShortcut({
        keys: [['control', 'y'], ['meta', 'y'], ['control', 'shift', 'z'], ['meta', 'shift', 'z']],
        callback: () => { redoRef.current?.(); },
        preventDefault: true,
        stopPropagation: true,
        group: 'schematiq:formatting',
      });
      // Escape clears the active "Find in table" search + its highlight, the way
      // browsers and spreadsheets do. `runOnlyIf` gates it on there being an
      // active search, so when nothing is being searched Escape keeps whatever
      // default grid behaviour it would otherwise have. Lives in the 'grid'
      // context, so it does not fire while a cell editor is open (Escape there
      // still cancels the edit).
      context.addShortcut({
        keys: [['escape']],
        callback: () => {
          const active = hotTableRef.current?.hotInstance;
          if (!active) return;
          try {
            if (searchTermRef) searchTermRef.current = null;
            lastAppliedSearchTermRef.current = null;
            searchDirtyRef.current = true;
            active.getPlugin('search').query('');
            active.render();
          } catch { /* instance may be mid-teardown */ }
        },
        runOnlyIf: () => Boolean(searchTermRef?.current),
        preventDefault: true,
        stopPropagation: true,
        group: 'schematiq:search',
      });
    } catch { /* instance may be mid-teardown or context unavailable */ }
  }, [hotTableRef, searchTermRef]);

  // Runs after every render, but the identity guard makes it a no-op except on
  // the first render after a new grid instance appears. Deliberately without a
  // dependency array: the grid remounts on `key` changes (sheet/view) and the
  // ref is populated by the wrapper after mount, so there is no dependency that
  // reliably marks "a new instance now exists".
  const shortcutInstanceRef = useRef<HotTableClass['hotInstance'] | null>(null);
  useEffect(() => {
    const hot = hotTableRef.current?.hotInstance;
    if (!hot || shortcutInstanceRef.current === hot) return;
    shortcutInstanceRef.current = hot;
    registerFormatShortcuts(hot);
  });

  const markFilterSettingsInitOnly = useCallback((instance?: HotTableClass['hotInstance']) => {
    const hot = instance ?? hotTableRef.current?.hotInstance;
    if (!hot) return;
    try {
      const settings = hot.getSettings() as { _initOnlySettings?: string[] };
      if (!Array.isArray(settings._initOnlySettings)) settings._initOnlySettings = [];
      // `contextMenu` is included for the same reason: it is now an object
      // config (custom Data-sheet items), and letting the wrapper re-push it on
      // every re-render re-initializes the context-menu plugin. A clear (which
      // re-renders without changing the grid `key`, so the grid is not
      // remounted) then re-inits the menu on each optimistic-edit render, which
      // cascades into a "Maximum update depth exceeded" loop. Marking it
      // init-only configures the menu once at construction; the config is a
      // stable reference and the grid remounts on sheet/column changes anyway.
      for (const key of ['filters', 'dropdownMenu', 'contextMenu']) {
        if (!settings._initOnlySettings.includes(key)) settings._initOnlySettings.push(key);
      }
    } catch { /* instance may be mid-teardown */ }
  }, [hotTableRef]);

  // Drive `markFilterSettingsInitOnly` from an effect rather than `afterInit`.
  // `afterInit` fires from inside Handsontable's constructor, before
  // @handsontable/react has assigned the instance onto the ref, so the
  // afterInit call read `hotTableRef.current?.hotInstance` as undefined and
  // silently no-opped -- leaving `filters`/`dropdownMenu`/`contextMenu` OUT of
  // `_initOnlySettings`. The wrapper then re-pushed `filters` through
  // updateSettings on the next unrelated re-render, re-initializing the filters
  // plugin and wiping the active filter, so a filter set from the dropdown
  // appeared to do nothing. This is the same ref-timing gotcha already handled
  // for `registerFormatShortcuts` above; the identity guard makes it a no-op
  // except on the first render after a new grid instance appears (the grid
  // remounts on sheet/view `key` changes, resetting `_initOnlySettings`).
  const filterInitInstanceRef = useRef<HotTableClass['hotInstance'] | null>(null);
  useEffect(() => {
    const hot = hotTableRef.current?.hotInstance;
    if (!hot || filterInitInstanceRef.current === hot) return;
    filterInitInstanceRef.current = hot;
    markFilterSettingsInitOnly(hot);
  });

  // Keep the "Find in table" highlight alive across re-renders without
  // re-scanning every cell on scroll frames (`beforeViewRender` fires on scroll).
  //
  // The Search plugin marks matches with transient `isSearchResult` cell meta
  // that a plain scroll render preserves, while updateSettings / loadData /
  // edits / sort / filter rebuild or shift cell meta. Only re-run search.query()
  // when marked dirty or when the search term changes.
  const reapplyingSearchRef = useRef(false);
  const searchDirtyRef = useRef(true);
  const lastAppliedSearchTermRef = useRef<string | null>(null);
  const reapplySearchHighlight = useCallback(() => {
    if (reapplyingSearchRef.current) return;
    const term = searchTermRef?.current;
    if (!term) {
      lastAppliedSearchTermRef.current = null;
      return;
    }
    if (!searchDirtyRef.current && lastAppliedSearchTermRef.current === term) return;
    const hot = hotTableRef.current?.hotInstance;
    if (!hot) return;
    try {
      const search = hot.getPlugin('search');
      if (!search?.isEnabled?.()) return;
      reapplyingSearchRef.current = true;
      search.query(term);
      lastAppliedSearchTermRef.current = term;
      searchDirtyRef.current = false;
    } catch { /* instance may be mid-teardown */ }
    finally { reapplyingSearchRef.current = false; }
  }, [hotTableRef, searchTermRef]);

  const runSearch = useCallback((term: string) => {
    const hot = hotTableRef.current?.hotInstance;
    if (!hot) return [];
    const normalized = term || null;
    if (searchTermRef) searchTermRef.current = normalized;
    const results = hot.getPlugin('search').query(term);
    // Fresh results are in the cell meta now, so the render below must not
    // scan again.
    lastAppliedSearchTermRef.current = normalized;
    searchDirtyRef.current = false;
    hot.render();
    return results;
  }, [hotTableRef, searchTermRef]);

  useEffect(() => {
    if (!searchApiRef) return undefined;
    const api: SheetSearchApi = { find: runSearch };
    searchApiRef.current = api;
    return () => {
      if (searchApiRef.current === api) searchApiRef.current = null;
    };
  }, [runSearch, searchApiRef]);

  // Renderer for the active grouping column: plain text plus a count badge on
  // the group's first row. With cells merged, only the top row of a group is
  // visible for this column, so the badge lands on the spanning cell.
  const renderGroupCell = useCallback(
    (
      instance: unknown,
      td: HTMLTableCellElement,
      visualRow: number,
      _col: number,
      _prop: string | number,
      value: unknown,
    ): void => {
      const hot = instance as any;
      const text = value == null ? '' : String(value);
      td.textContent = '';
      if (text) {
        const singleWrap = document.createElement('div');
        singleWrap.className = 'workspace-cell-clamp';
        singleWrap.setAttribute('dir', 'auto');
        singleWrap.textContent = text;
        td.appendChild(singleWrap);
      }
      td.style.verticalAlign = 'top';
      if (activeSheet !== 'data' || flatSortMode) return;

      const key = groupKeyAtVisual(hot, visualRow);
      if (!key) return;
      // Only the first row of a run carries the badge.
      if (visualRow > 0 && groupKeyAtVisual(hot, visualRow - 1) === key) return;

      const rowCount = typeof hot?.countRows === 'function' ? hot.countRows() : 0;
      let span = 1;
      for (let i = visualRow + 1; i < rowCount && groupKeyAtVisual(hot, i) === key; i++) span++;
      if (span <= 1) return;

      td.textContent = '';
      const wrap = document.createElement('div');
      wrap.style.display = 'flex';
      wrap.style.flexDirection = 'column';
      wrap.style.alignItems = 'flex-start';
      wrap.style.gap = '4px';

      const nameEl = document.createElement('span');
      nameEl.className = 'workspace-cell-clamp';
      nameEl.setAttribute('dir', 'auto');
      nameEl.textContent = text;
      nameEl.style.fontWeight = '500';
      nameEl.style.wordBreak = 'break-word';

      const badge = document.createElement('span');
      badge.textContent = `${span} ${groupBadgeNoun}`;
      badge.style.alignSelf = 'flex-start';
      badge.style.fontSize = '11px';
      badge.style.lineHeight = '1.4';
      badge.style.padding = '0 6px';
      badge.style.borderRadius = '9999px';
      badge.style.background = 'hsl(var(--muted))';
      badge.style.color = 'hsl(var(--muted-foreground))';
      badge.style.whiteSpace = 'nowrap';

      wrap.appendChild(nameEl);
      wrap.appendChild(badge);
      td.appendChild(wrap);
    },
    [activeSheet, flatSortMode, groupBadgeNoun, groupKeyAtVisual],
  );

  const schemaRows = useMemo(() => {
    return schemaColumns.map((column) => ({
      // Display-only: the canonical `column.name` remains the edit identity
      // (handleChanges/handleBeforeRemoveRow read it from schemaColumns, not
      // from this displayed value). No formatColumnName fallback here: this cell
      // is editable, so a plain canonical name must show verbatim (e.g. "status",
      // not "Status") to match what an edit operates on.
      name: column.display_name || column.name || '',
      definition: column.definition || '',
      rationale: column.rationale || '',
      allowed_values: Array.isArray(column.allowed_values) ? column.allowed_values.join(', ') : '',
      value_kind: column.value_kind || '',
    }));
  }, [schemaColumns]);

  // Tracks in-progress spare-row edits on the Schema sheet before `name` is
  // entered (or while `schemaAPI.addColumn` is in flight) so a background
  // schema refresh does not wipe uncommitted fields and edits typed while
  // creation is in flight are flushed once the column exists.
  const schemaSpareRowRef = useRef(createEmptySchemaSpareRowState());
  useEffect(() => {
    schemaSpareRowRef.current = createEmptySchemaSpareRowState();
  }, [sessionId]);

  useEffect(() => {
    if (activeSheet !== 'schema') return;
    const state = schemaSpareRowRef.current;
    if (state.creatingColumnName || !hasSchemaSpareRowDraft(state)) return;
    const hot = hotTableRef.current?.hotInstance;
    if (!hot || typeof hot.setDataAtRowProp !== 'function') return;
    const spareRowIndex = schemaColumns.length;
    const activeEditor = typeof hot.getActiveEditor === 'function' ? hot.getActiveEditor() : null;
    const editorOpen = Boolean(
      activeEditor && typeof activeEditor.isOpened === 'function' && activeEditor.isOpened(),
    );
    const editingSameRowProp =
      editorOpen && activeEditor?.row === spareRowIndex ? String(activeEditor?.prop ?? '') : null;
    const editorValue =
      editorOpen && typeof activeEditor?.getValue === 'function' ? activeEditor.getValue() : undefined;

    const changesToRestore: Array<[number, string, string]> = [];
    for (const field of SCHEMA_SPARE_ROW_FIELDS) {
      if (field === editingSameRowProp) continue;
      const draftVal = state.draft[field];
      if (!draftVal) continue;
      const currentVal = String(hot.getDataAtRowProp(spareRowIndex, field) ?? '');
      if (!currentVal) {
        changesToRestore.push([spareRowIndex, field, draftVal]);
      }
    }
    if (changesToRestore.length > 0) {
      try {
        hot.setDataAtRowProp(changesToRestore, 'silent');
        if (
          editorOpen &&
          activeEditor &&
          typeof activeEditor.isOpened === 'function' &&
          !activeEditor.isOpened() &&
          typeof activeEditor.beginEditing === 'function'
        ) {
          activeEditor.beginEditing();
          if (editorValue !== undefined && typeof activeEditor.setValue === 'function') {
            activeEditor.setValue(editorValue);
          }
        }
      } catch {
        /* ignore if grid is mid-teardown */
      }
    }
  }, [activeSheet, schemaColumns.length, schemaRows, hotTableRef]);

  const observationUnitRows = useMemo(() => {
    const unit = schema?.observation_unit;
    const exampleNames = Array.isArray(unit?.example_names) ? unit.example_names.join(', ') : '';

    return [
      { field: 'name', value: unit?.name || '' },
      { field: 'definition', value: unit?.definition || '' },
      { field: 'example_names', value: exampleNames },
    ];
  }, [schema?.observation_unit]);

  const unitLabel = useMemo(
    () =>
      semanticGrid
        ? (schema?.observation_unit?.name ? formatColumnName(schema.observation_unit.name) : 'Observation Unit')
        : 'unit_name',
    [schema?.observation_unit?.name, semanticGrid],
  );

  // Compute content-aware initial widths for Data-sheet columns while keeping
  // the returned map referentially stable when appended rows produce the exact
  // same widths (so `sheetColumns` / `hotColumns` do not churn during streaming).
  const smartWidthsRef = useRef<Record<string, number>>({});
  const smartColumnWidths = useMemo(() => {
    if (activeSheet !== 'data') return smartWidthsRef.current;
    const next: Record<string, number> = {
      _row_name: computeSmartColumnWidth({
        label: unitLabel,
        values: dataRows.map((r) => r._row_name),
        minWidth: COL_WIDTH_PROVENANCE_MIN,
        maxWidth: COL_WIDTH_PROVENANCE_MAX,
      }),
      _source_document: computeSmartColumnWidth({
        label: 'Source Document',
        values: dataRows.map((r) => r._source_document),
        minWidth: COL_WIDTH_PROVENANCE_MIN,
        maxWidth: COL_WIDTH_PROVENANCE_MAX,
      }),
    };
    for (const name of dataColumnNames) {
      const colMeta = schemaColumns.find((c) => c.name === name);
      const definition = colMeta?.definition?.trim();
      next[name] = computeSmartColumnWidth({
        label: columnDisplayLabel(name),
        values: dataRows.map((r) => r[name]),
        valueKind: colMeta?.value_kind,
        allowedValues: colMeta?.allowed_values,
        hasHeaderTooltip: Boolean(definition),
      });
    }
    const prev = smartWidthsRef.current;
    const nextKeys = Object.keys(next);
    if (
      nextKeys.length === Object.keys(prev).length &&
      nextKeys.every((k) => prev[k] === next[k])
    ) {
      return prev;
    }
    smartWidthsRef.current = next;
    return next;
  }, [activeSheet, columnDisplayLabel, dataColumnNames, dataRows, schemaColumns, unitLabel]);

  const sheetColumns = useMemo((): SheetColumn[] => {
    if (activeSheet === 'schema') {
      return [
        { key: 'name', label: 'name', width: 180, headerTooltip: SCHEMA_COLUMN_HEADER_TOOLTIPS.name },
        {
          key: 'definition',
          label: 'definition',
          width: 360,
          headerTooltip: SCHEMA_COLUMN_HEADER_TOOLTIPS.definition,
        },
        {
          key: 'rationale',
          label: 'rationale',
          width: 320,
          headerTooltip: SCHEMA_COLUMN_HEADER_TOOLTIPS.rationale,
        },
        {
          key: 'allowed_values',
          label: 'allowed_values',
          width: 260,
          headerTooltip: SCHEMA_COLUMN_HEADER_TOOLTIPS.allowed_values,
        },
        {
          key: 'value_kind',
          label: 'value_kind',
          width: 120,
          type: 'dropdown',
          source: [...VALUE_KIND_OPTIONS],
          headerTooltip: SCHEMA_COLUMN_HEADER_TOOLTIPS.value_kind,
        },
      ];
    }

    if (activeSheet === 'unit') {
      return [
        {
          key: 'field',
          label: 'field',
          width: 190,
          readOnly: true,
          renderer: renderObservationUnitFieldCell,
        },
        { key: 'value', label: 'value', width: 680 },
      ];
    }

    // Order the two provenance columns so the active grouping column is
    // leftmost (and carries the merge + badge renderer); the other follows.
    const unitNameCol = {
      key: '_row_name',
      label: unitLabel,
      width: manualColumnWidths?._row_name ?? smartColumnWidths._row_name ?? 220,
      readOnly: true,
    };
    const sourceDocCol = {
      key: '_source_document',
      label: 'Source Document',
      width: manualColumnWidths?._source_document ?? smartColumnWidths._source_document ?? 220,
      readOnly: true,
      renderer: renderClampedTextCell,
    };
    const groupCol = dataView === 'by_unit' ? unitNameCol : sourceDocCol;
    const otherCol = dataView === 'by_unit' ? sourceDocCol : unitNameCol;

    return [
      { ...groupCol, renderer: renderGroupCell },
      otherCol,
      ...dataColumnNames.map((name) => {
        // Mirror the legacy DataTable header behaviour: the data column's
        // header explains itself with the schema definition on hover.
        const colMeta = schemaColumns.find((c) => c.name === name);
        const definition = colMeta?.definition?.trim();
        const isColored = Boolean(coloredColumns?.has(name));
        const label = columnDisplayLabel(name);
        const width = manualColumnWidths?.[name] ?? smartColumnWidths[name] ?? 190;
        return {
          key: name,
          label,
          width,
          headerTooltip: definition || undefined,
          renderer: isColored ? renderCategoryPill : renderClampedTextCell,
        };
      }),
    ];
  }, [activeSheet, dataColumnNames, columnDisplayLabel, schemaColumns, unitLabel, dataView, renderGroupCell, coloredColumns, renderCategoryPill, manualColumnWidths, smartColumnWidths]);

  const sheet = useMemo((): { rows: Record<string, any>[]; columns: SheetColumn[]; minSpareRows?: number } => {
    if (activeSheet === 'schema') {
      return {
        rows: schemaRows,
        minSpareRows: 1,
        columns: sheetColumns,
      };
    }

    if (activeSheet === 'unit') {
      return {
        rows: observationUnitRows,
        columns: sheetColumns,
      };
    }

    return {
      rows: dataRows,
      columns: sheetColumns,
    };
  }, [activeSheet, dataRows, observationUnitRows, schemaRows, sheetColumns]);

  useEffect(() => {
    searchDirtyRef.current = true;
  }, [sheet.rows, sheetColumns]);

  // Stable ids for Data-sheet rows (physical index -> id), used to key cell
  // formats so they follow the row, not its position in the grid.
  const dataRowIds = useMemo(() => dataRowFormatIds(data.rows), [data.rows]);

  // Format key for a physical cell. Data rows use their stable id; the small
  // Schema and Observation Unit sheets keep their row index.
  const formatKeyAt = useCallback((physicalRow: number, physicalCol: number): string | null => {
    const column = sheetColumns[physicalCol];
    if (!column) return null;
    const rowId = activeSheet === 'data' ? dataRowIds[physicalRow] : String(physicalRow);
    if (rowId === undefined) return null;
    return cellFormatKey(activeSheet, rowId, column.key);
  }, [activeSheet, dataRowIds, sheetColumns]);

  useEffect(() => {
    if (!cellFormatKeyRef) return;
    cellFormatKeyRef.current = (visualRow: number, visualCol: number) => {
      const hot = hotTableRef.current?.hotInstance;
      const physicalRow = hot && typeof hot.toPhysicalRow === 'function' ? hot.toPhysicalRow(visualRow) : visualRow;
      const physicalCol = hot && typeof hot.toPhysicalColumn === 'function' ? hot.toPhysicalColumn(visualCol) : visualCol;
      if (physicalRow == null || physicalRow < 0 || physicalCol == null || physicalCol < 0) return null;
      return formatKeyAt(physicalRow, physicalCol);
    };
  }, [cellFormatKeyRef, formatKeyAt, hotTableRef]);

  const valueKindByColumn = useMemo(() => {
    const map = new Map<string, string>();
    for (const c of schemaColumns) {
      if (c.value_kind) map.set(c.name, c.value_kind);
    }
    return map;
  }, [schemaColumns]);

  const cellsCallback = useCallback((row: number, col: number) => {
    const props: { readOnly?: boolean; className?: string } = {};
    const column = sheet.columns[col];
    if (column?.readOnly) props.readOnly = true;
    if (activeSheet === 'unit' && column?.key === 'value') {
      const field = String(sheet.rows[row]?.field || '');
      props.readOnly = !EDITABLE_OBSERVATION_UNIT_FIELDS.has(field);
    }
    // A new column (the spare row) gets its kind from the next discovery or an
    // edit after it exists; its value_kind cell is not editable yet.
    if (activeSheet === 'schema' && column?.key === 'value_kind' && !schemaColumns[row]) {
      props.readOnly = true;
    }
    const formatKey = formatKeyAt(row, col);
    const formatClasses = formatKey ? getCellFormatClasses(cellFormats[formatKey]) : '';
    const classes: string[] = [];
    if (formatClasses) classes.push(formatClasses);

    if (activeSheet === 'data' && column) {
      if (dataGrounding[row]?.[column.key]) classes.push('has-grounding');
      if (dataConfirmedEmpty[row]?.[column.key]) classes.push('cell-confirmed-empty');
      if (dataUngrounded[row]?.[column.key]) classes.push('cell-ungrounded');
      if (dataOffList[row]?.[column.key]) classes.push('cell-off-list');
      if (semanticGrid) {
        const kind = valueKindByColumn.get(column.key);
        if (kind === 'number' || kind === 'date') classes.push('workspace-cell-numeric');
        if (dataHumanEdited[row]?.[column.key]) classes.push('cell-human-edited');
      }
    }
    if (classes.length > 0) props.className = classes.join(' ');
    if (activeSheet === 'data' && column && extractingColumns?.has(column.key) && !(dataRows[row]?.[column.key]?.trim())) {
      props.className = [props.className, 'cell-extracting'].filter(Boolean).join(' ');
    }
    return props;
  }, [
    activeSheet,
    cellFormats,
    dataConfirmedEmpty,
    dataGrounding,
    dataHumanEdited,
    dataOffList,
    dataRows,
    dataUngrounded,
    extractingColumns,
    formatKeyAt,
    schemaColumns,
    semanticGrid,
    sheet,
    valueKindByColumn,
  ]);

  const cellsCallbackRef = useRef(cellsCallback);
  cellsCallbackRef.current = cellsCallback;
  const stableCells = useCallback(
    (row: number, col: number) => cellsCallbackRef.current(row, col),
    [],
  );

  const prevFormatVersionRef = useRef(formatVersion);

  // Re-apply merges whenever the displayed data, grouping column, or grid size
  // changes. gridSize is a dep because Handsontable re-applies width/height via
  // its own settings update on resize, after which the merges must be restored.
  // When cell formats change (formatVersion bump), invalidate Handsontable's
  // cached cell meta and re-render in place so the grid keeps selection, scroll,
  // and undo — instead of remounting via a React key change.
  useEffect(() => {
    applyGroupMerges();

    const formatChanged = prevFormatVersionRef.current !== formatVersion;
    prevFormatVersionRef.current = formatVersion;
    if (!formatChanged) return;

    const hot = hotTableRef.current?.hotInstance;
    if (!hot) return;

    const selection = hot.getSelected();
    try {
      hot.updateSettings({ cells: stableCells });
      hot.render();
    } catch { /* instance may be mid-teardown */ }

    if (selection && selection.length > 0) {
      try {
        hot.selectCells(selection);
      } catch { /* selection may be invalid mid-teardown */ }
    }
  }, [applyGroupMerges, formatVersion, gridSize, hotTableRef, sheet.rows, sheetColumns, stableCells]);

  // Re-render Handsontable when the extracting columns change so the shimmer on
  // empty cells appears and clears in place, preserving scroll and selection.
  const firstExtractingRenderRef = useRef(true);
  useEffect(() => {
    if (firstExtractingRenderRef.current) {
      firstExtractingRenderRef.current = false;
      return;
    }
    const hot = hotTableRef.current?.hotInstance;
    if (!hot) return;
    try {
      hot.render();
    } catch { /* instance may be mid-teardown */ }
  }, [extractingColumns, hotTableRef]);

  const isCompactRows = rowDensity === 'compact';

  // Recompute row heights in place when the row density changes.
  //
  // Compact mode swaps the row sizing strategy: `autoRowSize` (measure each
  // row from its content) off and a fixed `rowHeights` on; Balanced and
  // Expanded both use `autoRowSize`, with CSS line-clamping active in Balanced.
  // AutoRowSize keeps a per-row height cache that it does NOT clear on mode
  // switches, so clearing the cache and forcing a full recompute + render keeps
  // the row-header overlay aligned with the actual row heights.
  const prevRowDensityRef = useRef<RowDensity>(rowDensity);
  useEffect(() => {
    if (prevRowDensityRef.current === rowDensity) return;
    prevRowDensityRef.current = rowDensity;

    const hot = hotTableRef.current?.hotInstance;
    if (!hot) return;

    try {
      hot.updateSettings({
        wordWrap: !isCompactRows,
        autoRowSize: !isCompactRows,
        rowHeights: isCompactRows ? COMPACT_ROW_HEIGHT : undefined,
      });
      const autoRowSize = hot.getPlugin('autoRowSize');
      if (autoRowSize?.clearCache) {
        autoRowSize.clearCache();
        if (!isCompactRows) {
          autoRowSize.calculateAllRowsHeight?.();
        }
      }
      hot.render();
      applyGroupMerges();
    } catch { /* instance may be mid-teardown */ }
  }, [applyGroupMerges, isCompactRows, rowDensity, hotTableRef]);

  // When the user clicks "Reset column widths", clear Handsontable's internal
  // manualColumnResize cache so smart content-aware widths take effect at once.
  const prevManualWidthsCountRef = useRef(Object.keys(manualColumnWidths ?? {}).length);
  useEffect(() => {
    const nextCount = Object.keys(manualColumnWidths ?? {}).length;
    const wasCustomized = prevManualWidthsCountRef.current > 0;
    prevManualWidthsCountRef.current = nextCount;
    if (!wasCustomized || nextCount > 0) return;

    const hot = hotTableRef.current?.hotInstance;
    if (!hot) return;
    try {
      const resizePlugin = hot.getPlugin('manualColumnResize') as
        | { clearManualSize?: (col: number) => void }
        | null;
      if (resizePlugin?.clearManualSize) {
        for (let i = 0; i < sheetColumns.length; i += 1) {
          resizePlugin.clearManualSize(i);
        }
      }
      const autoRowSize = hot.getPlugin('autoRowSize');
      if (autoRowSize?.clearCache) {
        autoRowSize.clearCache();
        if (!isCompactRows) autoRowSize.calculateAllRowsHeight?.();
      }
      hot.render();
      applyGroupMerges();
    } catch { /* instance may be mid-teardown */ }
  }, [applyGroupMerges, hotTableRef, isCompactRows, manualColumnWidths, sheetColumns.length]);

  // Coalesce cell edit/clear toasts. Handsontable can split one visual clear
  // into several afterChange batches (e.g. a 1-cell batch plus the rest), which
  // otherwise produces both a per-cell "Cell cleared" toast and a "N cells
  // cleared" summary. Accumulate across a short window and show a single toast:
  // the detailed one when exactly one cell changed in total, the summary
  // otherwise.
  const editToastRef = useRef<{
    cleared: number;
    updated: number;
    failed: number;
    total: number;
    single: { cleared: boolean; label: string; column: string } | null;
    timer: ReturnType<typeof setTimeout> | null;
  }>({ cleared: 0, updated: 0, failed: 0, total: 0, single: null, timer: null });

  const flushEditToast = useCallback(() => {
    const a = editToastRef.current;
    if (a.timer) { clearTimeout(a.timer); a.timer = null; }
    const { cleared, updated, failed, total, single } = a;
    editToastRef.current = { cleared: 0, updated: 0, failed: 0, total: 0, single: null, timer: null };
    if (total === 0) return;
    if (failed > 0) {
      toast({
        title: 'Some cells could not be saved',
        description: `${failed} of ${total} update${total > 1 ? 's' : ''} failed.`,
        variant: 'destructive',
      });
    } else if (total === 1 && single) {
      toast({
        title: single.cleared ? 'Cell cleared' : 'Cell updated',
        description: `${single.label} / ${single.column}`,
      });
    } else {
      const allCleared = updated === 0;
      toast({ title: allCleared ? `${cleared} cells cleared` : `${cleared + updated} cells updated` });
    }
  }, [toast]);

  const queueEditToast = useCallback(
    (batch: {
      succeeded: number;
      failed: number;
      allCleared: boolean;
      single: { cleared: boolean; label: string; column: string } | null;
    }) => {
      const a = editToastRef.current;
      a.total += batch.succeeded + batch.failed;
      a.failed += batch.failed;
      if (batch.allCleared) a.cleared += batch.succeeded;
      else a.updated += batch.succeeded;
      // Keep the detailed label only while the whole interaction is a single cell.
      if (a.total === 1 && batch.single) a.single = batch.single;
      else a.single = null;
      if (a.timer) clearTimeout(a.timer);
      a.timer = setTimeout(flushEditToast, 250);
    },
    [flushEditToast],
  );

  // Apply a batch of cell writes through the standard edit pipeline: optimistic
  // React update up front, the persisting PUTs, one summary toast, then a
  // refresh. Shared by direct edits and by undo/redo (which replay the inverse
  // or forward batch), so the paths can never drift.
  const applyCellUpdates = useCallback((updates: CellUpdate[]) => {
    if (!sessionId || updates.length === 0) return;

    onOptimisticCellEdit(
      updates.map((u) => ({
        identity: { rowName: u.rowName, sourceDocument: u.sourceDocument, rowIndex: u.rowIndexId },
        column: u.column,
        value: u.value,
      })),
    );

    const allCleared = updates.every((u) => u.value.trim() === '');

    // Persist the whole batch through PUT /schematiq/cells in chunks, sent one
    // after another. One request per cell used to rewrite and re-upload the
    // data file once per cell behind the backend's session lock; a ~200-cell
    // column clear then ran past the 30s client timeout and most cells were
    // reported as "could not be saved" even though nothing was wrong with them.
    //
    // `raw` is set only when replaying a bulk rewrite's own prior/new state
    // (reextraction undo/redo, a deleted column's restore) -- it is sent as a
    // restore so the backend writes it back verbatim and does not stamp
    // manually_edited on a value the user never actually typed. A genuine
    // manual edit never carries `raw` and is sent as a plain value.
    const items: CellBatchItem[] = updates.map((u) => {
      const item: CellBatchItem = { row_name: u.rowName, column: u.column, value: u.raw !== undefined ? '' : u.value };
      if (u.sourceDocument) item.source_document = u.sourceDocument;
      if (u.rowIndexId != null) item.row_index = u.rowIndexId;
      if (u.raw !== undefined) {
        item.is_restore = true;
        item.restore = u.raw;
      }
      return item;
    });

    (async () => {
      let failed = 0;
      for (let start = 0; start < items.length; start += CELL_BATCH_SIZE) {
        const chunk = items.slice(start, start + CELL_BATCH_SIZE);
        try {
          const response = await schematiqAPI.updateCells(sessionId, chunk);
          const results = Array.isArray(response?.results) ? response.results : [];
          const chunkFailed = results.length === chunk.length
            ? results.filter((r) => !r.ok).length
            : chunk.length;
          if (chunkFailed > 0) {
            const firstError = results.find((r) => !r.ok)?.error;
            if (firstError) console.warn('Cell batch: some updates failed:', firstError);
          }
          failed += chunkFailed;
        } catch (err) {
          console.warn('Cell batch request failed:', err);
          failed += chunk.length;
        }
      }
      const succeeded = updates.length - failed;

      let single: { cleared: boolean; label: string; column: string } | null = null;
      if (updates.length === 1 && failed === 0) {
        const u = updates[0];
        const rowLabel = u.rowName || (u.rowIndexId != null ? `Row ${u.rowIndexId + 1}` : 'Row');
        single = { cleared: allCleared, label: rowLabel, column: u.column };
      }
      queueEditToast({ succeeded, failed, allCleared, single });

      onRefreshData();
    })();
  }, [onOptimisticCellEdit, onRefreshData, queueEditToast, sessionId]);

  // Hand the parent a live reference to applyCellUpdates so a bulk server-side
  // rewrite (re-extraction, fill-empty-cells) undo/redo command -- recorded up
  // in the Workspace page, which owns the edit-history stack but not this
  // pipeline -- can replay through the exact same optimistic-patch/persist/
  // refresh path as a manual edit, instead of a second implementation drifting
  // out of sync with this one.
  useEffect(() => {
    if (applyCellUpdatesRef) applyCellUpdatesRef.current = applyCellUpdates;
  }, [applyCellUpdatesRef, applyCellUpdates]);

  const handleChanges = useCallback((changes: any[] | null, source: string) => {
    if (!changes || source === 'loadData' || !sessionId) return;

    // --- Data sheet: batch every cell edit/clear in this change set into a
    // single request group and a single summary toast. Handsontable delivers a
    // whole column-clear or multi-cell delete as one `afterChange` call with N
    // entries; firing a toast + refresh per entry produced the "Cell updated"
    // spam and the flicker from N racing refreshes.
    //
    // It also reports *visual* row indices, but `data.rows` is in physical
    // order. Grouping applies mergeCells and filters/sorting may be active, so
    // visual != physical; resolving the row without converting targeted the
    // wrong record (or an empty spare row) and made clears fail with
    // "Row ... not found" for some cells. Convert once via the live instance.
    if (activeSheet === 'data') {
      const hot = hotTableRef.current?.hotInstance;
      const toPhysicalRow = (visualRow: number): number =>
        hot && typeof hot.toPhysicalRow === 'function' ? hot.toPhysicalRow(visualRow) : visualRow;

      const updates: CellUpdate[] = [];
      const inverseUpdates: CellUpdate[] = [];
      let unidentified = 0;

      for (const change of changes) {
        const [visualRowIndex, prop, oldValue, newValue] = change;
        if (oldValue === newValue || prop == null) continue;
        const key = String(prop);
        if (key.startsWith('_')) continue;

        const sourceRow: DataRow | undefined = data.rows[toPhysicalRow(visualRowIndex)];
        const rowName = sourceRow?.row_name || sourceRow?._unit_name || '';
        const rowIndexId = sourceRow?._row_index;
        const sourceDocument = sourceRow?._source_document || sourceRow?._parent_document;

        if (!rowName && rowIndexId == null) {
          unidentified += 1;
          continue;
        }

        updates.push({ rowName, sourceDocument, rowIndexId, column: key, value: String(newValue ?? '') });
        inverseUpdates.push({ rowName, sourceDocument, rowIndexId, column: key, value: String(oldValue ?? '') });
      }

      if (updates.length === 0) {
        if (unidentified > 0) {
          toast({
            title: 'Cell update failed',
            description: 'Could not identify which row to update.',
            variant: 'destructive',
          });
          onRefreshData();
        }
        return;
      }

      // Apply the whole batch to React state up front, in one atomic update, so
      // the grid does not revert while the writes are in flight. A single call
      // (rather than one per cell) keeps a multi-cell clear from triggering a
      // render cascade inside Handsontable's synchronous afterChange.
      applyCellUpdates(updates);

      // Record the batch as one history entry: Ctrl/Cmd+Z restores the previous
      // values, Ctrl/Cmd+Y (or Shift+Z) reapplies them, both through the same
      // pipeline. Undo/redo replay via applyCellUpdates (which does not record),
      // so they never stack a command.
      onRecordEdit?.({
        undo: () => applyCellUpdates(inverseUpdates),
        redo: () => applyCellUpdates(updates),
      });

      return;
    }

    const spareRowsWithName = new Set<number>();
    if (activeSheet === 'schema') {
      // Pre-fold any non-`name` edits on the spare row from the same `changes`
      // batch before processing `name`, so a multi-cell paste into the spare
      // row captures every field in the single `addColumn` request.
      for (const [rIdx, p, oldV, newV] of changes) {
        if (oldV === newV || p == null) continue;
        if (!schemaColumns[rIdx] && String(p) === 'name' && String(newV || '').trim()) {
          spareRowsWithName.add(rIdx);
        }
      }
      if (spareRowsWithName.size > 0) {
        for (const [rIdx, p, oldV, newV] of changes) {
          if (oldV === newV || p == null || !spareRowsWithName.has(rIdx)) continue;
          const k = String(p);
          if (isSchemaSpareRowField(k)) {
            schemaSpareRowRef.current = recordSchemaSpareRowEdit(
              schemaSpareRowRef.current,
              k,
              newV,
            );
          }
        }
      }
    }

    for (const change of changes) {
      const [rowIndex, prop, oldValue, newValue] = change;
      if (oldValue === newValue || prop == null) continue;
      const key = String(prop);

      if (activeSheet === 'schema') {
        const existing = schemaColumns[rowIndex];
        const editable = ['name', 'definition', 'rationale', 'allowed_values', 'value_kind'];
        if (!editable.includes(key)) continue;

        if (!existing && key === 'name' && String(newValue || '').trim()) {
          // A brand-new column is created from the spare schema row. Merge live
          // grid values with `schemaSpareRowRef.current` so fields typed before
          // `name` survive even if a background refresh re-rendered the grid.
          const hot = hotTableRef.current?.hotInstance;
          const readRowCell = (field: string): string =>
            hot ? String(hot.getDataAtRowProp(rowIndex, field) ?? '') : '';
          const consumed = consumeSchemaSpareRowForCreate(
            schemaSpareRowRef.current,
            newValue,
            readRowCell,
          );
          if (!consumed) continue;
          schemaSpareRowRef.current = consumed.nextState;
          const createdName = consumed.addColumnPayload.name;

          schemaAPI.addColumn(sessionId, consumed.addColumnPayload)
            .then(async () => {
              const finished = finishSchemaSpareRowCreate(schemaSpareRowRef.current);
              schemaSpareRowRef.current = finished.nextState;

              const editReq: Record<string, any> = { old_name: createdName, reprocess: false };
              let hasEditReq = false;
              if (finished.queuedEdits.definition !== undefined) {
                editReq.definition = finished.queuedEdits.definition;
                hasEditReq = true;
              }
              if (finished.queuedEdits.rationale !== undefined) {
                editReq.rationale = finished.queuedEdits.rationale;
                hasEditReq = true;
              }
              if (finished.queuedEdits.allowed_values !== undefined) {
                editReq.allowed_values = parseAllowedValues(finished.queuedEdits.allowed_values) ?? [];
                hasEditReq = true;
              }
              try {
                if (hasEditReq) {
                  await schemaAPI.editColumn(sessionId, editReq as any);
                }
              } catch {
                /* best-effort follow-up flush; onRefresh below syncs canonical state */
              }

              toast({ title: 'Schema column added' });
              onEditFollowUp('schema', [createdName]);
              onRefresh();
            })
            .catch((err: any) => {
              schemaSpareRowRef.current = rollbackSchemaSpareRowCreate(
                schemaSpareRowRef.current,
                consumed.addColumnPayload,
              );
              toast({
                title: 'Column add failed',
                description: err?.response?.data?.detail || err?.message || 'Could not add column',
                variant: 'destructive',
              });
              onRefresh();
            });
          continue;
        }

        if (!existing) {
          if (isSchemaSpareRowField(key) && !spareRowsWithName.has(rowIndex)) {
            schemaSpareRowRef.current = recordSchemaSpareRowEdit(
              schemaSpareRowRef.current,
              key,
              newValue,
            );
          }
          continue;
        }


        const request: any = { old_name: existing.name, reprocess: false };
        if (key === 'name') request.new_name = String(newValue || '').trim();
        if (key === 'definition') request.definition = String(newValue || '');
        if (key === 'rationale') request.rationale = String(newValue || '');
        if (key === 'allowed_values') {
          // Emptying the cell intentionally clears allowed_values; send [] so the
          // backend distinguishes "cleared" from "unchanged" (undefined is dropped by axios).
          request.allowed_values = parseAllowedValues(newValue) ?? [];
        }
        if (key === 'value_kind') {
          // "" clears the kind. The backend keeps allowed_values consistent with
          // the new kind (only a category keeps a list); the follow-up below
          // offers to re-extract the column.
          request.value_kind = String(newValue || '');
        }

        const affectedColumn = key === 'name' ? String(newValue || '').trim() : existing.name;

        schemaAPI.editColumn(sessionId, request)
          .then(() => {
            toast({ title: 'Schema updated', description: existing.name });
            if (affectedColumn) onEditFollowUp('schema', [affectedColumn]);
            onRefresh();
          })
          .catch((err: any) => {
            toast({
              title: 'Schema update failed',
              description: err?.response?.data?.detail || err?.message || 'Could not update schema',
              variant: 'destructive',
            });
            onRefresh();
          });
      }

      if (activeSheet === 'unit') {
        const editedField = observationUnitRows[rowIndex]?.field;
        if (!EDITABLE_OBSERVATION_UNIT_FIELDS.has(editedField)) continue;

        const nextValues = observationUnitRows.reduce<Record<string, unknown>>((values, row) => {
          values[row.field] = row.value;
          return values;
        }, {});
        nextValues[editedField] = newValue;

        const name = String(nextValues.name ?? '').trim();
        const definition = String(nextValues.definition ?? '').trim();

        if (!name || definition.length < 10) {
          toast({
            title: 'Observation unit not saved',
            description: 'The name is required and the definition needs at least 10 characters.',
            variant: 'destructive',
          });
          onRefresh();
          continue;
        }

        observationUnitAPI.updateDefinition(sessionId, {
          name,
          definition,
          example_names: parseAllowedValues(nextValues.example_names),
        })
          .then((result) => {
            onEditFollowUp('unit');
            onRefresh();
          })
          .catch((err: any) => {
            toast({
              title: 'Observation unit update failed',
              description: err?.response?.data?.detail || err?.message || 'Could not update the observation unit',
              variant: 'destructive',
            });
            onRefresh();
          });
      }
    }
  }, [activeSheet, applyCellUpdates, data.rows, hotTableRef, observationUnitRows, onEditFollowUp, onRecordEdit, onRefresh, onRefreshData, schemaColumns, sessionId, toast]);

  // Delete one or more schema columns (header + values, from both the Schema
  // and Data views) via the schema API, then refresh. Shared by every
  // deletion entry point: the Schema-sheet row-delete, the Data-sheet
  // grid-column-delete, the right-click "Delete column" menu item, and the
  // Delete-key-on-selected-header shortcut -- so undo/redo only needs to be
  // implemented once.
  // Guards against a double-fire of the same delete action (e.g. a rapid
  // double click, or two Ctrl+Y presses replaying redo). Without it the first
  // call deletes the column, the second fails "column not found" (a spurious
  // "Column delete failed" toast), and the second call's write races the
  // refresh's getData so the grid momentarily blanks. Lives inside
  // deleteSchemaColumnsRaw (rather than only in the wrapper below) so it
  // covers every caller, including the redo closure that calls the raw
  // function directly.
  const deletingColumnsRef = useRef(false);

  // The bare delete, with no undo recording -- used both as the forward half
  // of a fresh delete and to replay the same action as a "redo" (recording a
  // new undo command on redo would let the two stacks fork and double-push).
  // Reports which names actually succeeded so a partial failure can still be
  // undone for the columns that were really deleted.
  const deleteSchemaColumnsRaw = useCallback(
    (names: string[]): Promise<{ succeeded: string[]; failed: string[] }> => {
      if (names.length === 0 || !sessionId || deletingColumnsRef.current) {
        return Promise.resolve({ succeeded: [], failed: [] });
      }
      deletingColumnsRef.current = true;
      return Promise.allSettled(names.map((name) => schemaAPI.deleteColumn(sessionId, name)))
        .then((results) => {
          const succeeded: string[] = [];
          const failed: string[] = [];
          results.forEach((result, i) => {
            (result.status === 'fulfilled' ? succeeded : failed).push(names[i]);
          });
          if (failed.length > 0) {
            // A single failure is the common case (one column targeted via the
            // context menu) -- show the backend's actual reason instead of a
            // bare count, matching what the pre-consolidation per-site .catch
            // blocks used to surface.
            const firstReason = (results.find((r) => r.status === 'rejected') as PromiseRejectedResult | undefined)?.reason;
            const detail = failed.length === 1
              ? (firstReason?.response?.data?.detail || firstReason?.message || 'Could not delete column')
              : `${failed.length} of ${names.length} columns could not be deleted.`;
            toast({ title: 'Column delete failed', description: detail, variant: 'destructive' });
          } else {
            toast({
              title: names.length > 1 ? 'Columns deleted' : 'Column deleted',
              description: names.join(', '),
            });
          }
          // Deleting a column does not change the row data we display, so do a
          // schema-only refresh (no data reload). Combined with the
          // column-independent dataRows above, the grid's `data` prop keeps its
          // identity, so only the `columns` prop changes and Handsontable drops
          // the column in place without resetting horizontal scroll.
          return Promise.resolve(onSchemaRefresh()).then(() => ({ succeeded, failed }));
        })
        .finally(() => {
          deletingColumnsRef.current = false;
        });
    },
    [onSchemaRefresh, sessionId, toast],
  );

  const deleteSchemaColumns = useCallback(
    (names: string[]) => {
      if (names.length === 0 || !sessionId) return;

      // Snapshot full column metadata (to recreate it) and every row's current
      // value for these columns (to replay them back in), so the delete can be
      // undone by recreating the column and restoring its values through the
      // same optimistic-patch/persist/refresh pipeline manual edits use. Taken
      // BEFORE the delete request so it reflects what is about to be lost.
      const snapshotByName = new Map(
        names
          .map((name) => schemaColumns.find((c) => c.name === name))
          .filter((c): c is ColumnInfo & { allowed_values?: string[] } => Boolean(c))
          .map((c) => [c.name, c] as const),
      );
      // Original position of each column, so undo can recreate it exactly
      // where it was instead of at the end (addColumn's default). Kept
      // separate from snapshotByName rather than widening that map's value
      // type.
      const originalIndexByName = new Map(names.map((name) => [name, schemaColumns.findIndex((c) => c.name === name)] as const));

      const cellUpdatesByColumn = new Map<string, CellUpdate[]>();
      data.rows.forEach((row) => {
        const rowName = row.row_name || row._unit_name || '';
        const sourceDocument = row._source_document || row._parent_document;
        const rowIndexId = row._row_index;
        names.forEach((name) => {
          const raw = row.data?.[name];
          const value = extractDisplayValue(raw);
          if (!value) return; // nothing to restore -- a freshly re-added column starts blank anyway
          const list = cellUpdatesByColumn.get(name) ?? [];
          // `raw` carries the original cell object through so undo restores it
          // verbatim via restoreCell (applyCellUpdates) instead of stamping
          // manually_edited on a value the user never touched.
          list.push({ rowName, sourceDocument, rowIndexId, column: name, value, raw });
          cellUpdatesByColumn.set(name, list);
        });
      });

      deleteSchemaColumnsRaw(names)
        .then(({ succeeded }) => {
          // Scope undo/redo to only the columns that were actually deleted --
          // a partial failure must not lose undo for the ones that succeeded,
          // and redo must not retry the one that didn't.
          if (succeeded.length === 0) return;
          const snapshot = succeeded
            .map((name) => {
              const col = snapshotByName.get(name);
              return col ? { col, originalIndex: originalIndexByName.get(name) ?? -1 } : null;
            })
            .filter((entry): entry is { col: ColumnInfo & { allowed_values?: string[] }; originalIndex: number } => Boolean(entry));
          const cellUpdates = succeeded.flatMap((name) => cellUpdatesByColumn.get(name) ?? []);

          onRecordEdit?.({
            undo: async () => {
              // Restore sequentially, in ascending original-index order: each
              // insert shifts everything after it, so inserting lower indices
              // first is what keeps every later `position` valid against the
              // list state at the moment that insert happens (deleting columns
              // at indices 1 and 3, then restoring 1 before 3, reproduces the
              // original order -- restoring 3 before 1 would not).
              // This reproduces the original order only when the schema hasn't
              // changed since the delete: `originalIndex` was captured then
              // and is not re-validated here, so an add/remove elsewhere in
              // the meantime makes it stale -- the restored column can land in
              // a different (but always valid; the route clamps out-of-range
              // positions) slot than it started in.
              const ordered = [...snapshot].sort((a, b) => a.originalIndex - b.originalIndex);
              const failedNames: string[] = [];
              for (const { col, originalIndex } of ordered) {
                try {
                  await schemaAPI.addColumn(sessionId, {
                    name: col.name,
                    definition: col.definition || '',
                    rationale: col.rationale,
                    allowed_values: col.allowed_values,
                    data_type: col.data_type,
                    position: originalIndex >= 0 ? originalIndex : undefined,
                    // col.name is already canonical, so the backend's normal
                    // derive-from-name would always yield display_name=None,
                    // dropping the column's original user-typed label -- pass
                    // it through explicitly instead.
                    display_name: col.display_name,
                  });
                } catch {
                  failedNames.push(col.name);
                }
              }
              await onSchemaRefresh();
              if (cellUpdates.length > 0) applyCellUpdates(cellUpdates);
              if (failedNames.length > 0) {
                toast({
                  title: 'Undo failed',
                  description: `${failedNames.length} of ${snapshot.length} column${snapshot.length > 1 ? 's' : ''} could not be restored.`,
                  variant: 'destructive',
                });
              } else {
                toast({
                  title: succeeded.length > 1 ? 'Columns restored' : 'Column restored',
                  description: succeeded.join(', '),
                });
              }
            },
            // Deletes by name only, independent of position -- redo after a
            // position-aware undo still works correctly with no changes here.
            redo: () => { void deleteSchemaColumnsRaw(succeeded); },
          });
        });
    },
    [applyCellUpdates, data.rows, deleteSchemaColumnsRaw, onRecordEdit, onSchemaRefresh, schemaColumns, sessionId, toast],
  );

  useEffect(() => {
    if (deleteColumnsRef) deleteColumnsRef.current = deleteSchemaColumns;
  }, [deleteColumnsRef, deleteSchemaColumns]);

  const handleBeforeRemoveRow = useCallback(
    (_index: number, _amount: number, physicalRows: number[], _source?: string): boolean | void => {
      // The observation-unit sheet has a fixed set of structural rows
      // (name / definition / example_names). Their values are editable, but the
      // rows themselves must never be removed, so block deletion outright.
      if (activeSheet === 'unit') {
        toast({
          title: 'Cannot delete this row',
          description: 'Observation unit fields are fixed. Edit the value instead of removing the row.',
          variant: 'destructive',
        });
        return false;
      }

      // Row removal only deletes a schema column when done on the Schema sheet.
      // On other sheets, fall through to Handsontable's default behavior.
      if (activeSheet !== 'schema' || !sessionId) return;

      const names = physicalRows
        .map((rowIndex) => schemaColumns[rowIndex]?.name)
        .filter((name): name is string => Boolean(name && name.trim()));

      if (names.length === 0) return;

      deleteSchemaColumns(names);

      // Cancel Handsontable's local removal; the schema state refresh inside
      // deleteSchemaColumns re-renders the grid from the server's updated
      // schema, keeping the Schema and Data tabs in sync with a single source
      // of truth.
      return false;
    },
    [activeSheet, deleteSchemaColumns, schemaColumns, sessionId, toast],
  );

  const handleBeforeRemoveCol = useCallback(
    (_index: number, _amount: number, physicalColumns: number[], _source?: string): boolean | void => {
      // Removing a grid column only maps to a schema-column deletion on the Data
      // sheet. On the Schema / Unit sheets the columns are fixed structural
      // fields (name/definition/... and field/value), so block removal there.
      if (activeSheet !== 'data') {
        toast({
          title: 'Cannot delete this column',
          description: 'Columns can only be removed on the Data sheet. Edit structural fields in place instead.',
          variant: 'destructive',
        });
        return false;
      }

      if (!sessionId) return false;

      const keys = physicalColumns
        .map((colIndex) => sheet.columns[colIndex]?.key)
        .filter((key): key is string => Boolean(key));

      // The leading provenance/grouping columns (_row_name, _source_document)
      // are not schema columns and must never be deleted.
      if (keys.some((key) => key.startsWith('_'))) {
        toast({
          title: 'Cannot delete this column',
          description: 'Source and unit columns are fixed and cannot be removed.',
          variant: 'destructive',
        });
        return false;
      }

      const names = keys.filter((key) => schemaColumns.some((col) => col.name === key));
      if (names.length === 0) return false;

      deleteSchemaColumns(names);

      // Cancel the local removal; the schema state refresh inside
      // deleteSchemaColumns re-renders the grid from the server's updated
      // schema so Data and Schema tabs stay in sync.
      return false;
    },
    [activeSheet, deleteSchemaColumns, schemaColumns, sessionId, sheet.columns, toast],
  );

  // Resolve the schema-column names covered by the current grid selection,
  // excluding the fixed provenance columns (_row_name / _source_document).
  // Shared by the "Delete column" menu item and the Delete-key shortcut.
  const selectedSchemaColumnNames = useCallback(
    (hot: any): string[] => {
      const selection: number[][] = typeof hot?.getSelected === 'function' ? hot.getSelected() || [] : [];
      const colIndices = selectedColumnIndices(selection);
      return schemaColumnKeysForCols(colIndices, sheet.columns, schemaColumns);
    },
    [schemaColumns, sheet.columns],
  );

  // Resolve the "Fill empty cells" scope for the current selection: the unit
  // row names and schema column keys that are covered AND still blank. Cells
  // that already hold a value are excluded from both sets, so a row/column
  // that is entirely filled in never appears in the resulting scope (and a
  // selection with nothing blank resolves to null, disabling the menu item).
  // Provenance columns (_row_name / _source_document) never count as targets.
  const selectedEmptyCellScope = useCallback(
    (hot: any): { rows: string[]; columns: string[] } | null => {
      if (activeSheet !== 'data') return null;
      const selection: number[][] = typeof hot?.getSelected === 'function' ? hot.getSelected() || [] : [];
      if (selection.length === 0) return null;

      const toPhysicalRow = typeof hot.toPhysicalRow === 'function' ? hot.toPhysicalRow.bind(hot) : undefined;
      return emptyCellScope(selection, dataRows, sheet.columns, schemaColumns, toPhysicalRow);
    },
    [activeSheet, dataRows, schemaColumns, sheet.columns],
  );

  // Resolve the "Wrong, try again" scope for the current selection: every
  // cell covered, filled or not (unlike selectedEmptyCellScope). Only safe
  // for a single contiguous range -- see selectedCellScope for why a
  // multi-range selection resolves to null here.
  const selectedWrongAnswerScope = useCallback(
    (hot: any): WrongCellScope | null => {
      if (activeSheet !== 'data') return null;
      const selection: number[][] = typeof hot?.getSelected === 'function' ? hot.getSelected() || [] : [];
      if (selection.length === 0) return null;

      const toPhysicalRow = typeof hot.toPhysicalRow === 'function' ? hot.toPhysicalRow.bind(hot) : undefined;
      return selectedCellScope(selection, dataRows, sheet.columns, schemaColumns, toPhysicalRow);
    },
    [activeSheet, dataRows, schemaColumns, sheet.columns],
  );

  // Excel-style: when one or more whole columns are selected (by clicking the
  // column header) and the user presses Delete/Backspace, remove the column(s)
  // entirely rather than clearing cell contents. A partial (cell-level)
  // selection keeps the default behaviour, which clears contents and routes
  // through handleChanges.
  const handleBeforeKeyDown = useCallback(
    (event: KeyboardEvent) => {
      if (activeSheet !== 'data') return;
      if (event.key !== 'Delete' && event.key !== 'Backspace') return;
      const hot = hotTableRef.current?.hotInstance as any;
      if (!hot?.selection?.isSelectedByColumnHeader?.()) return;
      const names = selectedSchemaColumnNames(hot);
      if (names.length === 0) return;
      event.stopImmediatePropagation();
      event.preventDefault();
      deleteSchemaColumns(names);
    },
    [activeSheet, deleteSchemaColumns, hotTableRef, selectedSchemaColumnNames],
  );

  // Latest-value ref so the menu configs below can be built once (stable
  // references) while still acting on current data. Rebuilding the dropdown
  // config whenever `sheet`/`schemaColumns` re-memo (every data refresh) would
  // change its reference and make the @handsontable/react wrapper re-push — and
  // thus re-initialize — the filters plugin, wiping the active filter that
  // `markFilterSettingsInitOnly` works to preserve.
  const menuActionsRef = useRef<{
    selectedNames: (hot: any) => string[];
    deleteColumns: (names: string[]) => void;
    emptyScope: (hot: any) => { rows: string[]; columns: string[] } | null;
    fillEmptyCells: (scope: { rows: string[]; columns: string[] }) => void;
    wrongScope: (hot: any) => WrongCellScope | null;
    retryWrongCells: (scope: WrongCellScope) => void;
  }>({
    selectedNames: () => [],
    deleteColumns: () => {},
    emptyScope: () => null,
    fillEmptyCells: () => {},
    wrongScope: () => null,
    retryWrongCells: () => {},
  });
  menuActionsRef.current = {
    selectedNames: selectedSchemaColumnNames,
    deleteColumns: deleteSchemaColumns,
    emptyScope: selectedEmptyCellScope,
    fillEmptyCells: (scope: { rows: string[]; columns: string[] }) => fillEmptyCellsRef.current?.(scope),
    wrongScope: selectedWrongAnswerScope,
    retryWrongCells: (scope: WrongCellScope) => retryWrongCellsRef.current?.(scope),
  };

  // Custom Data-sheet menu items shared by the right-click context menu and the
  // column-header dropdown. Handsontable disables its native "Remove column"
  // whenever the grid uses an object data source *or* a `columns` option (both
  // true here), so column deletion was unreachable from either menu. These add a
  // working "Delete column" (removes the schema column, header + values, via the
  // schema API) and a "Clear cell(s)" item that is not header-gated like the
  // native "Clear column". Built with a stable identity (see menuActionsRef).
  const customColumnMenuItems = useMemo(
    () => ({
      inspect_schema_column: {
        name: 'Edit column schema…',
        hidden(this: any): boolean {
          return !inspectColumnRef.current;
        },
        disabled(this: any): boolean {
          return menuActionsRef.current.selectedNames(this).length !== 1;
        },
        callback(this: any): void {
          const names = menuActionsRef.current.selectedNames(this);
          if (names.length === 1) inspectColumnRef.current?.(names[0]);
        },
      },
      delete_schema_column: {
        name(this: any): string {
          return menuActionsRef.current.selectedNames(this).length > 1 ? 'Delete columns' : 'Delete column';
        },
        disabled(this: any): boolean {
          return menuActionsRef.current.selectedNames(this).length === 0;
        },
        callback(this: any): void {
          menuActionsRef.current.deleteColumns(menuActionsRef.current.selectedNames(this));
        },
      },
      clear_selected_cells: {
        name: 'Clear cell(s)',
        disabled(this: any): boolean {
          const selection = typeof this?.getSelected === 'function' ? this.getSelected() : null;
          return !selection || selection.length === 0;
        },
        callback(this: any): void {
          // Routes through afterChange -> handleChanges, which persists the
          // empties and shows a single summary toast.
          if (typeof this?.emptySelectedCells === 'function') this.emptySelectedCells('edit');
        },
      },
      fill_empty_cells: {
        name: 'Fill empty cells',
        disabled(this: any): boolean {
          return menuActionsRef.current.emptyScope(this) === null;
        },
        callback(this: any): void {
          const scope = menuActionsRef.current.emptyScope(this);
          if (scope) menuActionsRef.current.fillEmptyCells(scope);
        },
      },
      retry_wrong_cells: {
        name: 'Wrong, try again',
        disabled(this: any): boolean {
          return menuActionsRef.current.wrongScope(this) === null;
        },
        callback(this: any): void {
          const scope = menuActionsRef.current.wrongScope(this);
          if (scope) menuActionsRef.current.retryWrongCells(scope);
        },
      },
    }),
    [],
  );

  // Right-click context menu (Data sheet only; other sheets keep the default).
  const contextMenuConfig = useMemo(() => {
    if (activeSheet !== 'data') return true;
    return {
      items: {
        ...customColumnMenuItems,
        sep_1: { name: '---------' },
        copy: {},
        cut: {},
      },
    };
  }, [activeSheet, customColumnMenuItems]);

  // Column-header dropdown (the ▼ button). This is a *separate* menu from the
  // context menu; the default one is what showed the greyed-out "Remove column",
  // so the header dropdown also needs the custom items. The predefined
  // `filter_*` keys are re-included so the "Filter by condition/value" UI is
  // preserved.
  // Adds an occurrence count to each "Filter by value" item ("district (12)").
  // Stable identity, so the wrapper's per-render updateSettings re-push is a
  // no-op for this hook.
  const filterValueCountLabeler = useMemo(
    () => createFilterValueCountLabeler(() => hotTableRef.current?.hotInstance),
    [hotTableRef],
  );

  const dropdownMenuConfig = useMemo(() => {
    if (activeSheet !== 'data') return true;
    return {
      items: {
        ...customColumnMenuItems,
        sep_1: { name: '---------' },
        filter_by_condition: {},
        filter_operators: {},
        filter_by_condition2: {},
        filter_by_value: {},
        filter_action_bar: {},
      },
    };
  }, [activeSheet, customColumnMenuItems]);

  const hotColumns = useMemo(
    () =>
      sheetColumns.map((column) => ({
        data: column.key,
        readOnly: column.readOnly,
        width: column.width,
        ...(column.renderer ? { renderer: column.renderer } : {}),
        ...(column.type === 'dropdown'
          ? { type: 'dropdown', source: column.source, strict: true, allowInvalid: false }
          : {}),
      })),
    [sheetColumns],
  );

  const hotColHeaders = useMemo(
    () => sheetColumns.map(formatSheetColHeader),
    [sheetColumns],
  );

  // Ephemeral floating preview card for truncated cells in Compact / Balanced
  // density modes. Never steals keyboard focus from Handsontable so arrow-key
  // navigation keeps working smoothly.
  const [cellPreview, setCellPreview] = useState<{
    label: string;
    text: string;
    top: number;
    left: number;
  } | null>(null);
  const [previewCopied, setPreviewCopied] = useState(false);

  // Dismiss the preview on sheet / density / session change, Escape, or window resize.
  useEffect(() => {
    setCellPreview(null);
  }, [activeSheet, rowDensity, sessionId, dataView]);

  useEffect(() => {
    if (!cellPreview) return;
    setPreviewCopied(false);
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape') setCellPreview(null);
    };
    const onResize = () => setCellPreview(null);
    window.addEventListener('keydown', onKeyDown, true);
    window.addEventListener('resize', onResize);
    return () => {
      window.removeEventListener('keydown', onKeyDown, true);
      window.removeEventListener('resize', onResize);
    };
  }, [cellPreview]);

  const hotHandlersRef = useRef({
    activeSheet,
    rowDensity,
    isCompactRows,
    sheetColumns,
    dataGrounding,
    syncHotTableDimensions,
    applyGroupMerges,
    syncHeaderOverlayScroll,
    reapplySearchHighlight,
    handleBeforeRemoveRow,
    handleBeforeRemoveCol,
    handleBeforeKeyDown,
    handleChanges,
    onColumnResize,
    onEditEnd,
    onSelectionChange,
    onGroundingHighlight,
    onFigureGrounding,
    onGroundingScrollRequest,
    onRequestSourcePanel,
  });
  hotHandlersRef.current = {
    activeSheet,
    rowDensity,
    isCompactRows,
    sheetColumns,
    dataGrounding,
    syncHotTableDimensions,
    applyGroupMerges,
    syncHeaderOverlayScroll,
    reapplySearchHighlight,
    handleBeforeRemoveRow,
    handleBeforeRemoveCol,
    handleBeforeKeyDown,
    handleChanges,
    onColumnResize,
    onEditEnd,
    onSelectionChange,
    onGroundingHighlight,
    onFigureGrounding,
    onGroundingScrollRequest,
    onRequestSourcePanel,
  };

  const handleHotAfterInit = useCallback(() => {
    searchDirtyRef.current = true;
    hotHandlersRef.current.syncHotTableDimensions();
    hotHandlersRef.current.applyGroupMerges();
    // markFilterSettingsInitOnly is driven by a post-mount effect instead:
    // at afterInit the wrapper has not yet assigned the instance onto the
    // ref, so calling it here would read undefined and silently no-op.
    hotHandlersRef.current.syncHeaderOverlayScroll();
  }, []);

  const handleHotAfterUpdateSettings = useCallback(() => {
    searchDirtyRef.current = true;
  }, []);

  const handleHotAfterLoadData = useCallback(() => {
    searchDirtyRef.current = true;
  }, []);

  const handleHotAfterScroll = useCallback(() => {
    hotHandlersRef.current.syncHeaderOverlayScroll();
    setCellPreview((prev) => (prev ? null : prev));
  }, []);

  const handleHotAfterColumnResize = useCallback((newSize: number, column: number) => {
    const h = hotHandlersRef.current;
    if (h.activeSheet !== 'data' || column < 0 || !Number.isFinite(newSize)) return;
    const hot = hotTableRef.current?.hotInstance;
    const physicalCol = hot && typeof hot.toPhysicalColumn === 'function' ? hot.toPhysicalColumn(column) : column;
    const colDef = h.sheetColumns[physicalCol];
    if (colDef?.key) {
      h.onColumnResize?.(colDef.key, newSize);
    }
    if (hot && !h.isCompactRows) {
      try {
        const autoRowSize = hot.getPlugin('autoRowSize');
        if (autoRowSize?.clearCache) {
          autoRowSize.clearCache();
          autoRowSize.calculateAllRowsHeight?.();
          hot.render();
          h.applyGroupMerges();
        }
      } catch { /* instance may be mid-teardown */ }
    }
  }, [hotTableRef]);

  const handleHotAfterBeginEditing = useCallback(() => {
    setCellPreview(null);
  }, []);

  const handleHotBeforeViewRender = useCallback(() => {
    hotHandlersRef.current.reapplySearchHighlight();
  }, []);

  const handleHotAfterViewRender = useCallback(() => {
    hotHandlersRef.current.syncHeaderOverlayScroll();
  }, []);

  const handleHotAfterColumnSort = useCallback(() => {
    searchDirtyRef.current = true;
    hotHandlersRef.current.applyGroupMerges();
  }, []);

  const handleHotAfterFilter = useCallback(() => {
    searchDirtyRef.current = true;
    hotHandlersRef.current.applyGroupMerges();
  }, []);

  const handleHotBeforeRemoveRow = useCallback(
    (index: number, amount: number, physicalRows: number[], source?: string) =>
      hotHandlersRef.current.handleBeforeRemoveRow(index, amount, physicalRows, source),
    [],
  );

  const handleHotBeforeRemoveCol = useCallback(
    (index: number, amount: number, physicalColumns: number[], source?: string) =>
      hotHandlersRef.current.handleBeforeRemoveCol(index, amount, physicalColumns, source),
    [],
  );

  const handleHotBeforeKeyDown = useCallback((event: KeyboardEvent) => {
    hotHandlersRef.current.handleBeforeKeyDown(event);
  }, []);

  const handleHotAfterChange = useCallback((changes: any[] | null, source: string) => {
    searchDirtyRef.current = true;
    hotHandlersRef.current.handleChanges(changes, source);
    if (source !== 'loadData') hotHandlersRef.current.onEditEnd();
  }, []);

  const handleHotAfterDeselect = useCallback(() => {
    hotHandlersRef.current.onEditEnd();
    setCellPreview(null);
  }, []);

  const handleHotAfterSelectionEnd = useCallback((row: number, col: number, row2: number, col2: number) => {
    const h = hotHandlersRef.current;
    if (row < 0 || col < 0 || row2 < 0 || col2 < 0) {
      h.onSelectionChange(null);
      h.onGroundingHighlight?.(null);
      h.onFigureGrounding?.(null);
      setCellPreview(null);
      return;
    }
    const fromRow = Math.min(row, row2);
    const toRow = Math.max(row, row2);
    const fromCol = Math.min(col, col2);
    const toCol = Math.max(col, col2);
    h.onSelectionChange({
      sheet: h.activeSheet,
      fromRow,
      toRow,
      fromCol,
      toCol,
    });

    // Show a floating full-text preview card when a single truncated cell is
    // selected in Compact or Balanced density mode.
    if (h.activeSheet === 'data' && h.rowDensity !== 'expanded' && fromRow === toRow && fromCol === toCol) {
      const hot = hotTableRef.current?.hotInstance;
      const column = h.sheetColumns[fromCol];
      const td = hot && typeof hot.getCell === 'function' ? (hot.getCell(fromRow, fromCol) as HTMLTableCellElement | null) : null;
      const rawVal = hot && typeof hot.getDataAtCell === 'function' ? hot.getDataAtCell(fromRow, fromCol) : null;
      const fullText = rawVal == null ? '' : String(rawVal).trim();
      if (td && column && fullText) {
        const contentEl = (td.querySelector('.workspace-cell-clamp') as HTMLElement | null) ?? td;
        const isTruncated =
          contentEl.scrollHeight > contentEl.clientHeight + 2 ||
          contentEl.scrollWidth > contentEl.clientWidth + 2;
        if (isTruncated) {
          const rect = td.getBoundingClientRect();
          const cardMaxWidth = Math.min(440, window.innerWidth - 24);
          const cardEstHeight = 220;
          const gap = 6;
          const margin = 12;
          let top = rect.bottom + gap;
          if (top + cardEstHeight > window.innerHeight - margin && rect.top - gap - cardEstHeight >= margin) {
            top = rect.top - gap - cardEstHeight;
          }
          top = Math.max(margin, Math.min(top, window.innerHeight - margin - 120));
          const left = Math.max(margin, Math.min(rect.left, window.innerWidth - margin - cardMaxWidth));
          setCellPreview({ label: column.label, text: fullText, top: Math.round(top), left: Math.round(left) });
        } else {
          setCellPreview(null);
        }
      } else {
        setCellPreview(null);
      }
    } else {
      setCellPreview(null);
    }

    // Report the top-left cell's grounding excerpts so the source panel
    // can highlight every place the value came from (all marked; the
    // first is scrolled into view) — and separately, every figure
    // citation, so the panel can show those figure images alongside it.
    if (h.onGroundingHighlight || h.onFigureGrounding) {
      let textExcerpts: TextExcerpt[] | null = null;
      let figureExcerpts: FigureExcerpt[] | null = null;
      if (h.activeSheet === 'data') {
        const column = h.sheetColumns[fromCol];
        const hot = hotTableRef.current?.hotInstance;
        const physicalRow = hot ? hot.toPhysicalRow(fromRow) : fromRow;
        const grounding =
          column && physicalRow != null && physicalRow >= 0
            ? h.dataGrounding[physicalRow]?.[column.key]
            : null;
        const excerpts = grounding?.excerpts ?? [];
        const texts = excerpts
          .filter((e): e is TextExcerpt => e.type !== 'figure')
          .filter((e) => Boolean(e.text && e.text.trim()));
        textExcerpts = texts.length > 0 ? texts : null;
        const figures = excerpts.filter((e): e is FigureExcerpt => e.type === 'figure');
        figureExcerpts = figures.length > 0 ? figures : null;
      }
      h.onGroundingHighlight?.(textExcerpts);
      h.onFigureGrounding?.(figureExcerpts);
    }
  }, [hotTableRef]);

  const handleHotAfterOnCellMouseDown = useCallback((event: MouseEvent, coords: { row: number; col: number }) => {
    const h = hotHandlersRef.current;
    if (h.activeSheet !== 'data' || coords.row < 0 || coords.col < 0) return;

    const column = h.sheetColumns[coords.col];
    if (!column || column.key === '_row_name') return;

    const hot = hotTableRef.current?.hotInstance;
    const physicalRow = hot ? hot.toPhysicalRow(coords.row) : coords.row;
    if (!h.dataGrounding[physicalRow]?.[column.key]) return;

    // Any click on a grounded cell re-scrolls the source panel to the
    // highlight (mousedown fires only on real clicks, so this never loops).
    h.onGroundingScrollRequest?.();

    // Open grounding on the top-right indicator only so single-click
    // selection and keyboard editing on grounded cells stay normal.
    const cellElement = (event.target as HTMLElement | null)?.closest('td');
    if (!cellElement) return;
    const rect = cellElement.getBoundingClientRect();
    const indicatorSize = 14;
    const clickX = event.clientX - rect.left;
    const clickY = event.clientY - rect.top;
    const inIndicatorRegion =
      clickX >= rect.width - indicatorSize && clickY <= indicatorSize;
    if (!inIndicatorRegion) return;

    // Ensure the Show Source panel is open and showing this cell's
    // evidence. The panel already tracks the current selection's
    // grounding (text highlights + figure images) via
    // onGroundingHighlight/onFigureGrounding, so this just guarantees
    // it's visible rather than duplicating that content in a popup.
    h.onRequestSourcePanel?.();
  }, [hotTableRef]);

  // Paint a subtle 3px completeness/grounding quality bar along the bottom edge
  // of each Data schema column header when semanticGrid is enabled. Lives in
  // afterGetColHeader reading refs so `colHeaders` never rebuilds on row appends.
  const handleHotAfterGetColHeader = useCallback((col: number, TH: HTMLTableCellElement) => {
    const existing = TH.querySelector<HTMLElement>('.workspace-col-health-bar');
    const h = hotHandlersRef.current;
    if (!semanticGridRef.current || h.activeSheet !== 'data' || col < 0) {
      existing?.remove();
      return;
    }
    const column = h.sheetColumns[col];
    if (!column || column.key.startsWith('_')) {
      existing?.remove();
      return;
    }
    const health = colHealthRef.current.get(column.key);
    if (!health || health.total === 0) {
      existing?.remove();
      return;
    }
    const bar = existing ?? document.createElement('div');
    if (!existing) {
      bar.className = 'workspace-col-health-bar';
      TH.appendChild(bar);
    }
    const plainFilledPct = Math.max(0, health.filledPct - health.groundedPct - health.ungroundedPct);
    bar.title = `${health.filledPct}% filled · ${health.groundedPct}% grounded · ${health.ungroundedPct}% ungrounded`;
    bar.style.setProperty('--pct-grounded', `${health.groundedPct}%`);
    bar.style.setProperty('--pct-plain', `${health.groundedPct + plainFilledPct}%`);
    bar.style.setProperty('--pct-ungrounded', `${health.filledPct}%`);
  }, []);

  if (!sessionId || sessionMissing) {
    return (
      <div className="flex h-full flex-col items-center justify-center gap-4 p-6 text-center">
        <p className="text-sm text-muted-foreground">
          {sessionMissing
            ? 'This project could not be found. It may have been removed, or the link may be out of date.'
            : 'Start or open a project to populate the workbook.'}
        </p>
        {(onNewProject || onImportProject) && (
          <div className="flex flex-wrap items-center justify-center gap-2">
            {onNewProject && (
              <Button size="sm" onClick={onNewProject}>
                New project
              </Button>
            )}
            {onImportProject && (
              <Button size="sm" variant="outline" onClick={onImportProject}>
                Import project
              </Button>
            )}
          </div>
        )}
      </div>
    );
  }

  return (
    <div
      ref={setGridContainerRef}
      className="workspace-grid-surface h-full w-full min-h-0 min-w-0"
      data-row-density={rowDensity}
      data-compact-rows={isCompactRows ? 'true' : undefined}
      style={{
        '--workspace-table-font': displayOptions.fontFamily === 'Mono'
          ? 'ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace'
          : displayOptions.fontFamily,
        '--workspace-table-font-size': `${displayOptions.fontSize}px`,
        '--workspace-table-font-weight': displayOptions.bold ? 600 : 400,
        '--workspace-table-font-style': displayOptions.italic ? 'italic' : 'normal',
        '--workspace-table-text-decoration': [
          displayOptions.underline ? 'underline' : '',
          displayOptions.strikethrough ? 'line-through' : '',
        ].filter(Boolean).join(' ') || 'none',
        '--workspace-table-text-align': displayOptions.align,
      } as CSSProperties}
    >
      <HotTableHost
        ref={hotTableRef}
        key={`${activeSheet}-${activeSheet === 'data' ? `${dataView}-${flatSortMode ? 'flat' : 'grp'}` : 'x'}`}
        className="workspace-hot"
        theme="ht-theme-main"
        data={sheet.rows}
        columns={hotColumns}
        colHeaders={hotColHeaders}
        rowHeaders
        width={gridSize.width || 320}
        height={gridSize.height || 260}
        stretchH="none"
        manualColumnResize
        manualRowResize
        // Measure each row's height across ALL of its cells, not just the ones
        // currently in the horizontal viewport. Handsontable virtualises columns,
        // so without this the row height tracks only the tallest *visible* cell:
        // scrolling right past a long wrapped cell shrinks the row, scrolling a
        // different long cell into view grows it, and the whole grid shifts
        // vertically as you scroll horizontally (the row you started on drifts
        // out of place). AutoRowSize caches a stable per-row height from the
        // full row, so a row keeps its height at any scroll position. See
        // handsontable/handsontable#493, #1213, #5241.
        wordWrap={!isCompactRows}
        autoRowSize={!isCompactRows}
        rowHeights={isCompactRows ? COMPACT_ROW_HEIGHT : undefined}
        contextMenu={contextMenuConfig}
        filters
        dropdownMenu={dropdownMenuConfig}
        modifyFiltersMultiSelectValue={filterValueCountLabeler}
        columnSorting={flatSortMode || !hasMultiRowGroup}
        copyPaste
        sanitizer={sanitizeCellHtml}
        // Required for the highlight, not for the query. getPlugin('search')
        // .query() sets `isSearchResult` on cell meta regardless, but the hook
        // that turns that into the htSearchResult class is guarded by the
        // plugin's isEnabled(), which reads this setting -- so without it, Find
        // jumped to the match and reported the count while highlighting nothing.
        search
        undo={false}
        minSpareRows={sheet.minSpareRows || 0}
        licenseKey="non-commercial-and-evaluation"
        afterInit={handleHotAfterInit}
        afterUpdateSettings={handleHotAfterUpdateSettings}
        afterLoadData={handleHotAfterLoadData}
        // Runs after Handsontable has drawn and (mis)clamped the header overlay's
        // scroll position, so the compensation above lands on final values.
        afterScrollHorizontally={handleHotAfterScroll}
        afterScrollVertically={handleHotAfterScroll}
        // Re-mark search matches before each paint so a wrapper re-render that
        // rebuilt the cell meta does not drop the active Find highlight.
        beforeViewRender={handleHotBeforeViewRender}
        afterViewRender={handleHotAfterViewRender}
        afterColumnSort={handleHotAfterColumnSort}
        afterColumnResize={handleHotAfterColumnResize}
        afterBeginEditing={handleHotAfterBeginEditing}
        afterFilter={handleHotAfterFilter}
        beforeRemoveRow={handleHotBeforeRemoveRow}
        beforeRemoveCol={handleHotBeforeRemoveCol}
        beforeKeyDown={handleHotBeforeKeyDown}
        afterChange={handleHotAfterChange}
        afterDeselect={handleHotAfterDeselect}
        afterSelectionEnd={handleHotAfterSelectionEnd}
        afterOnCellMouseDown={handleHotAfterOnCellMouseDown}
        afterGetColHeader={handleHotAfterGetColHeader}
        cells={stableCells}
      />
      {cellPreview &&
        typeof document !== 'undefined' &&
        createPortal(
          <div
            className="workspace-cell-preview-popover"
            role="dialog"
            aria-label={`Full value for ${cellPreview.label}`}
            style={{ top: cellPreview.top, left: cellPreview.left }}
            onMouseDown={(event) => event.stopPropagation()}
          >
            <div className="workspace-cell-preview-header">
              <span className="workspace-cell-preview-title" dir="auto">
                {cellPreview.label}
              </span>
              <div className="workspace-cell-preview-actions">
                <button
                  type="button"
                  className="workspace-cell-preview-btn"
                  title="Copy full text"
                  onClick={() => {
                    navigator.clipboard?.writeText(cellPreview.text).then(() => {
                      setPreviewCopied(true);
                      window.setTimeout(() => setPreviewCopied(false), 1500);
                    }).catch(() => { /* clipboard unavailable */ });
                  }}
                >
                  {previewCopied ? <Check className="h-3.5 w-3.5" /> : <Copy className="h-3.5 w-3.5" />}
                </button>
                <button
                  type="button"
                  className="workspace-cell-preview-btn"
                  title="Close (Esc)"
                  aria-label="Close cell preview"
                  onClick={() => setCellPreview(null)}
                >
                  <X className="h-3.5 w-3.5" />
                </button>
              </div>
            </div>
            <div className="workspace-cell-preview-body" dir="auto">
              {cellPreview.text}
            </div>
          </div>,
          document.body,
        )}
    </div>
  );
});
