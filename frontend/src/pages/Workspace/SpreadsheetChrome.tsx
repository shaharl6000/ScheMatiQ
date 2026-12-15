// Top menu bar and formatting toolbar for the workspace spreadsheet chrome.
// Parent: Workspace (index.tsx).

import { Check } from 'lucide-react';
import {
  AlignCenter,
  AlignLeft,
  AlignRight,
  ArrowLeftRight,
  Bold,
  ChevronDown,
  Download,
  FolderPlus,
  Italic,
  LifeBuoy,
  Loader2,
  Paintbrush,
  Plus,
  Printer,
  Quote,
  Redo2,
  RotateCw,
  Rows3,
  Save,
  Search,
  Sparkles,
  Strikethrough,
  Type,
  Underline,
  Undo2,
} from 'lucide-react';

import { ScheMatiQLogo } from '@/components/shared/ScheMatiQLogo';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';

import { CellLegend } from './CellLegend';
import { TABLE_FONT_OPTIONS, TABLE_FONT_SIZE_OPTIONS, WORKSPACE_MENUS } from './constants';
import { OpenProjectPopover } from './OpenProjectPopover';
import type {
  RowDensity,
  TableDisplayOptions,
  TableTextAlign,
  WorkspaceMenuAction,
  WorkspaceMenuItem,
} from './types';

const ROW_DENSITY_META: Record<RowDensity, { label: string; description: string }> = {
  compact: { label: 'Compact', description: 'Single line per row' },
  balanced: { label: 'Balanced', description: 'Up to 4 lines per row' },
  expanded: { label: 'Expanded', description: 'Full text height' },
};
const ROW_DENSITY_ORDER: RowDensity[] = ['compact', 'balanced', 'expanded'];

// Record over TableTextAlign, so TypeScript rejects a new alignment that has
// no label or icon. 'start' follows each cell's text direction, so it gets its
// own icon instead of looking like a fixed left alignment.
const TABLE_ALIGN_META: Record<TableTextAlign, { label: string; Icon: typeof AlignLeft }> = {
  start: { label: 'Auto', Icon: ArrowLeftRight },
  left: { label: 'Left', Icon: AlignLeft },
  center: { label: 'Center', Icon: AlignCenter },
  right: { label: 'Right', Icon: AlignRight },
};
const TABLE_ALIGN_ORDER: TableTextAlign[] = ['start', 'left', 'center', 'right'];

export function SpreadsheetChrome({
  projectTitle,
  sessionStatus,
  canUseProjectActions,
  displayOptions,
  onNewProject,
  onImportProject,
  onOpenSession,
  onOpenClassic,
  onProjectDetails,
  onRefresh,
  onPrint,
  onExport,
  onSaveProject,
  onSaveProjectWithDocs,
  onHome,
  onSearch,
  onOpenCommandPalette,
  onUndo,
  onRedo,
  onEstimateCost,
  onOpenChat,
  onSplitView,
  onCycleRowDensity,
  onSelectRowDensity,
  onResetColumnWidths,
  hasCustomColumnWidths,
  onKeyboardShortcuts,
  onRunPendingEdits,
  onAddDocuments,
  onApplyFormat,
  onReportIssue,
  onCite,
  rerunDisabled,
  rowDensity = 'balanced',
  canUndo,
  canRedo,
  onAddColumn,
  colorColumns,
  coloredColumns,
  onToggleColoredColumn,
  onSetAllColoredColumns,
  estimatingCost,
  minimalChrome,
}: {
  projectTitle: string;
  sessionStatus: string;
  canUseProjectActions: boolean;
  displayOptions: TableDisplayOptions;
  onNewProject: () => void;
  onImportProject: () => void;
  onOpenSession?: (sessionId: string, mode: 'load' | 'schematiq') => void;
  onOpenClassic: () => void;
  onProjectDetails: () => void;
  onRefresh: () => void;
  onPrint: () => void;
  onExport: () => void;
  onSaveProject: () => void;
  onSaveProjectWithDocs: () => void;
  onHome: () => void;
  onSearch: () => void;
  onOpenCommandPalette?: () => void;
  onUndo: () => void;
  onRedo: () => void;
  onEstimateCost: () => void;
  onOpenChat: () => void;
  onSplitView: () => void;
  onCycleRowDensity: () => void;
  onSelectRowDensity: (density: RowDensity) => void;
  onResetColumnWidths?: () => void;
  hasCustomColumnWidths?: boolean;
  onKeyboardShortcuts: () => void;
  onRunPendingEdits: () => void;
  onAddDocuments: () => void;
  onAddColumn?: () => void;
  onApplyFormat: (patch: Partial<TableDisplayOptions>) => void;
  onReportIssue: () => void;
  onCite: () => void;
  rerunDisabled: boolean;
  rowDensity?: RowDensity;
  canUndo?: boolean;
  canRedo?: boolean;
  colorColumns?: Array<{ name: string; label: string }>;
  coloredColumns?: Set<string>;
  onToggleColoredColumn?: (columnName: string) => void;
  onSetAllColoredColumns?: (colorAll: boolean) => void;
  estimatingCost?: boolean;
  minimalChrome?: boolean;
}) {
  // Exhaustive by construction: Record<WorkspaceMenuAction, ...> makes TypeScript
  // reject a new menu action that has no handler, which is what previously let
  // ~19 menu entries render as clickable no-ops.
  const menuActions: Record<WorkspaceMenuAction, () => void> = {
    newProject: onNewProject,
    importProject: onImportProject,
    openClassic: onOpenClassic,
    exportCsv: onExport,
    saveProject: onSaveProject,
    saveProjectWithDocs: onSaveProjectWithDocs,
    undo: onUndo,
    redo: onRedo,
    find: onSearch,
    openChat: onOpenChat,
    splitView: onSplitView,
    cycleRowDensity: onCycleRowDensity,
    keyboardShortcuts: onKeyboardShortcuts,
    projectDetails: onProjectDetails,
    reextract: onRunPendingEdits,
    addDocuments: onAddDocuments,
    estimateCost: onEstimateCost,
    refreshProject: onRefresh,
    reportIssue: onReportIssue,
    cite: onCite,
  };

  const isDisabled = (item: WorkspaceMenuItem) => {
    // Re-extract has its own gating (no session, nothing pending, or already
    // starting), which already covers the no-project case.
    if (item.action === 'reextract') return rerunDisabled;
    return Boolean(item.requiresProject) && !canUseProjectActions;
  };

  return (
    <div
      className="workspace-chrome"
      data-minimal={minimalChrome ? 'true' : undefined}
      role="toolbar"
      aria-label={minimalChrome ? 'ScheMatiQ navigation bar' : 'Spreadsheet menu and formatting toolbar'}
    >
      <div className="workspace-chrome-titlebar">
        <button
          type="button"
          className="workspace-file-mark"
          onClick={onHome}
          title="ScheMatiQ home"
          aria-label="ScheMatiQ home"
        >
          <ScheMatiQLogo className="workspace-file-mark-logo" />
          <span className="workspace-file-mark-name">ScheMatiQ</span>
        </button>
        {!minimalChrome && (
          <>
            <div className="workspace-file-title">
              <div className="workspace-file-name">{projectTitle}</div>
              <div className="workspace-file-status">{sessionStatus}</div>
            </div>
            <div className="workspace-menu-row">
              {WORKSPACE_MENUS.map((menu) => (
                <DropdownMenu key={menu.label}>
                  <DropdownMenuTrigger asChild>
                    <button className="workspace-menu-button" type="button">
                      {menu.label}
                    </button>
                  </DropdownMenuTrigger>
                  <DropdownMenuContent align="start" className="workspace-menu-content w-56">
                    {menu.items.map((item) => (
                      <DropdownMenuItem
                        key={item.action}
                        disabled={isDisabled(item)}
                        onClick={menuActions[item.action]}
                      >
                        {item.label}
                      </DropdownMenuItem>
                    ))}
                  </DropdownMenuContent>
                </DropdownMenu>
              ))}
            </div>
          </>
        )}
        <div className="workspace-chrome-links">
          <OpenProjectPopover
            onImportProject={onImportProject}
            onOpenSession={onOpenSession}
          />
          <button
            type="button"
            className="workspace-chrome-link cursor-pointer"
            onClick={onReportIssue}
            title="Report an issue"
            aria-label="Report an issue"
          >
            <LifeBuoy size={15} aria-hidden="true" />
          </button>
          <a
            href="https://youtube.com/watch?v=VILym_Ch0hg&feature=youtu.be"
            target="_blank"
            rel="noopener noreferrer"
            className="workspace-chrome-link"
            title="Demonstration video"
            aria-label="Demonstration video"
          >
            <i className="fa-brands fa-youtube"></i>
          </a>
          <a
            href="https://arxiv.org/pdf/2604.09237"
            target="_blank"
            rel="noopener noreferrer"
            className="workspace-chrome-link"
            title="arXiv paper"
            aria-label="arXiv paper"
          >
            <i className="ai ai-arxiv"></i>
          </a>
          <button
            type="button"
            className="workspace-chrome-link cursor-pointer"
            onClick={onCite}
            title="Cite ScheMatiQ"
            aria-label="Cite ScheMatiQ"
          >
            <Quote size={15} aria-hidden="true" />
          </button>
          <a
            href="https://github.com/shaharl6000/ScheMatiQ"
            target="_blank"
            rel="noopener noreferrer"
            className="workspace-chrome-link"
            title="Code on GitHub"
            aria-label="Code on GitHub"
          >
            <i className="fab fa-github"></i>
          </a>
          <a
            href="https://x.com/EliyaHabba/status/2043690798257250662"
            target="_blank"
            rel="noopener noreferrer"
            className="workspace-chrome-link"
            title="Twitter / X"
            aria-label="Twitter / X"
          >
            <i className="fa-brands fa-x-twitter"></i>
          </a>
        </div>
      </div>

      {!minimalChrome && (
      <div className="workspace-toolbar-row">
        <button
          className="workspace-toolbar-icon"
          type="button"
          onClick={onUndo}
          disabled={!canUseProjectActions || canUndo === false}
          title="Undo (⌘Z)"
          aria-label="Undo"
        >
          <Undo2 className="h-3.5 w-3.5" />
        </button>
        <button
          className="workspace-toolbar-icon"
          type="button"
          onClick={onRedo}
          disabled={!canUseProjectActions || canRedo === false}
          title="Redo (⇧⌘Z)"
          aria-label="Redo"
        >
          <Redo2 className="h-3.5 w-3.5" />
        </button>
        <span className="workspace-toolbar-separator" />

        <button className="workspace-toolbar-icon" type="button" onClick={onPrint} title="Print" aria-label="Print">
          <Printer className="h-3.5 w-3.5" />
        </button>
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <button className="workspace-toolbar-icon" type="button" disabled={!canUseProjectActions} title="Export / Save" aria-label="Export or save project">
              <Download className="h-3.5 w-3.5" />
            </button>
          </DropdownMenuTrigger>
          <DropdownMenuContent align="start" className="workspace-menu-content w-72">
            <DropdownMenuItem onClick={onExport} disabled={!canUseProjectActions}>
              <Download className="h-4 w-4 mr-2 shrink-0" />
              <div>
                <div>Download Table (.csv)</div>
                <div className="text-xs text-muted-foreground">Clean data for Excel, no metadata</div>
              </div>
            </DropdownMenuItem>
            <DropdownMenuItem onClick={onSaveProject} disabled={!canUseProjectActions}>
              <Save className="h-4 w-4 mr-2 shrink-0" />
              <div>
                <div>Save Project (.schematiq.json)</div>
                <div className="text-xs text-muted-foreground">Full project with schema and history, for reloading</div>
              </div>
            </DropdownMenuItem>
            <DropdownMenuItem onClick={onSaveProjectWithDocs} disabled={!canUseProjectActions}>
              <Save className="h-4 w-4 mr-2 shrink-0" />
              <div>
                <div>Save Project with Documents (.zip)</div>
                <div className="text-xs text-muted-foreground">Bundle including the original source files, so previews survive re-import</div>
              </div>
            </DropdownMenuItem>
          </DropdownMenuContent>
        </DropdownMenu>

        <span className="workspace-toolbar-separator" />

        <Popover>
          <PopoverTrigger asChild>
            <button
              className="workspace-toolbar-action"
              type="button"
              title="Text formatting (font, size, bold, align — saved locally)"
            >
              <Type className="h-3.5 w-3.5" />
              <span>Format</span>
              <ChevronDown className="h-3 w-3 opacity-60" />
            </button>
          </PopoverTrigger>
          <PopoverContent align="start" className="w-72 p-3 space-y-3">
            <div className="text-xs font-semibold text-foreground">Cell &amp; Table Formatting</div>
            <div className="flex items-center gap-2">
              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <button className="workspace-toolbar-select flex-1" type="button">
                    {displayOptions.fontFamily}
                    <ChevronDown className="h-3.5 w-3.5" />
                  </button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="start" className="workspace-menu-content w-40">
                  {TABLE_FONT_OPTIONS.map((font) => (
                    <DropdownMenuItem key={font} onClick={() => onApplyFormat({ fontFamily: font })}>
                      {font}
                    </DropdownMenuItem>
                  ))}
                </DropdownMenuContent>
              </DropdownMenu>
              <DropdownMenu>
                <DropdownMenuTrigger asChild>
                  <button className="workspace-toolbar-select w-16" type="button">
                    {displayOptions.fontSize}
                    <ChevronDown className="h-3.5 w-3.5" />
                  </button>
                </DropdownMenuTrigger>
                <DropdownMenuContent align="start" className="workspace-menu-content w-24">
                  {TABLE_FONT_SIZE_OPTIONS.map((size) => (
                    <DropdownMenuItem key={size} onClick={() => onApplyFormat({ fontSize: size })}>
                      {size}
                    </DropdownMenuItem>
                  ))}
                </DropdownMenuContent>
              </DropdownMenu>
            </div>
            <div className="flex items-center gap-1">
              <button className="workspace-toolbar-icon" type="button" data-active={displayOptions.bold} aria-pressed={displayOptions.bold} onClick={() => onApplyFormat({ bold: !displayOptions.bold })} title="Bold">
                <Bold className="h-3.5 w-3.5" />
              </button>
              <button className="workspace-toolbar-icon" type="button" data-active={displayOptions.italic} aria-pressed={displayOptions.italic} onClick={() => onApplyFormat({ italic: !displayOptions.italic })} title="Italic">
                <Italic className="h-3.5 w-3.5" />
              </button>
              <button className="workspace-toolbar-icon" type="button" data-active={displayOptions.underline} aria-pressed={displayOptions.underline} onClick={() => onApplyFormat({ underline: !displayOptions.underline })} title="Underline">
                <Underline className="h-3.5 w-3.5" />
              </button>
              <button className="workspace-toolbar-icon" type="button" data-active={displayOptions.strikethrough} aria-pressed={displayOptions.strikethrough} onClick={() => onApplyFormat({ strikethrough: !displayOptions.strikethrough })} title="Strikethrough">
                <Strikethrough className="h-3.5 w-3.5" />
              </button>
              <span className="workspace-toolbar-separator" />
              {TABLE_ALIGN_ORDER.map((value) => {
                const Meta = TABLE_ALIGN_META[value];
                return (
                  <button
                    key={value}
                    className="workspace-toolbar-icon"
                    type="button"
                    data-active={displayOptions.align === value}
                    aria-pressed={displayOptions.align === value}
                    onClick={() => onApplyFormat({ align: value })}
                    title={`Align: ${Meta.label}`}
                  >
                    <Meta.Icon className="h-3.5 w-3.5" />
                  </button>
                );
              })}
            </div>
          </PopoverContent>
        </Popover>

        <Popover>
          <PopoverTrigger asChild>
            <button
              className="workspace-toolbar-action"
              type="button"
              data-active={rowDensity !== 'balanced'}
              disabled={!canUseProjectActions}
              title={`Row height: ${ROW_DENSITY_META[rowDensity].label} (${ROW_DENSITY_META[rowDensity].description})`}
              aria-label={`Row density: ${ROW_DENSITY_META[rowDensity].label}`}
            >
              <Rows3 className="h-3.5 w-3.5" />
              <span>{ROW_DENSITY_META[rowDensity].label}</span>
              <ChevronDown className="h-3 w-3 opacity-60" />
            </button>
          </PopoverTrigger>
          <PopoverContent align="start" className="w-56 p-1.5">
            <div className="px-2 py-1 text-[11px] font-semibold text-muted-foreground">
              Row height
            </div>
            {ROW_DENSITY_ORDER.map((density) => {
              const meta = ROW_DENSITY_META[density];
              const active = rowDensity === density;
              return (
                <button
                  key={density}
                  type="button"
                  role="menuitemradio"
                  aria-checked={active}
                  onClick={() => onSelectRowDensity(density)}
                  className={`flex w-full items-start gap-2 rounded px-2 py-1.5 text-left text-xs transition-colors ${
                    active ? 'bg-accent text-accent-foreground' : 'hover:bg-accent/60'
                  }`}
                >
                  <Check className={`mt-0.5 h-3.5 w-3.5 shrink-0 ${active ? 'opacity-100' : 'opacity-0'}`} />
                  <span className="flex flex-col">
                    <span className="font-medium leading-tight">{meta.label}</span>
                    <span className="text-[11px] text-muted-foreground">{meta.description}</span>
                  </span>
                </button>
              );
            })}
            {hasCustomColumnWidths && onResetColumnWidths && (
              <>
                <div className="my-1 border-t border-border" />
                <button
                  type="button"
                  onClick={onResetColumnWidths}
                  className="flex w-full items-center gap-2 rounded px-2 py-1.5 text-left text-xs text-muted-foreground hover:bg-accent/60 hover:text-foreground"
                >
                  <RotateCw className="h-3.5 w-3.5 shrink-0" />
                  <span>Reset column widths</span>
                </button>
              </>
            )}
          </PopoverContent>
        </Popover>

        {colorColumns && coloredColumns && onToggleColoredColumn && onSetAllColoredColumns && (
          <Popover>
            <PopoverTrigger asChild>
              <button
                className="workspace-toolbar-action"
                type="button"
                data-active={coloredColumns.size > 0}
                aria-pressed={coloredColumns.size > 0}
                disabled={!canUseProjectActions || colorColumns.length === 0}
                title="Color repeating values by column (visual grouping only — does not indicate verification status)"
                aria-label="Color values by column"
              >
                <Paintbrush className="h-3.5 w-3.5" />
                {coloredColumns.size > 0 && <span>{coloredColumns.size}</span>}
              </button>
            </PopoverTrigger>
            <PopoverContent align="start" className="w-64 p-2.5">
              <div className="mb-1 text-xs font-semibold text-foreground">
                Color values by column
              </div>
              <p className="mb-2 text-[11px] leading-snug text-muted-foreground">
                Identical values get matching tints for visual grouping only. Colors do not indicate verification status.
              </p>
              <div className="mb-2 flex items-center gap-1.5">
                <button
                  type="button"
                  className="flex-1 rounded border border-border bg-background px-2 py-1 text-[11px] font-medium text-foreground hover:bg-accent disabled:opacity-50"
                  disabled={coloredColumns.size === colorColumns.length}
                  onClick={() => onSetAllColoredColumns(true)}
                >
                  Color all
                </button>
                <button
                  type="button"
                  className="flex-1 rounded border border-border bg-background px-2 py-1 text-[11px] font-medium text-foreground hover:bg-accent disabled:opacity-50"
                  disabled={coloredColumns.size === 0}
                  onClick={() => onSetAllColoredColumns(false)}
                >
                  Clear all
                </button>
              </div>
              <div className="max-h-56 space-y-0.5 overflow-y-auto pr-0.5">
                {colorColumns.map((col) => {
                  const checked = coloredColumns.has(col.name);
                  return (
                    <label
                      key={col.name}
                      className="flex cursor-pointer items-center gap-2 rounded px-1.5 py-1 text-xs text-foreground hover:bg-accent/60"
                    >
                      <input
                        type="checkbox"
                        checked={checked}
                        onChange={() => onToggleColoredColumn(col.name)}
                        className="h-3.5 w-3.5 rounded border-border accent-primary"
                      />
                      <span className="truncate" title={col.label}>
                        {col.label}
                      </span>
                    </label>
                  );
                })}
              </div>
            </PopoverContent>
          </Popover>
        )}

        <span className="workspace-toolbar-separator" />

        {onAddColumn && (
          <button
            className="workspace-toolbar-action"
            type="button"
            onClick={onAddColumn}
            disabled={!canUseProjectActions}
            title="Add a new schema column"
          >
            <Plus className="h-3.5 w-3.5" />
            <span>Add column</span>
          </button>
        )}
        <button
          className="workspace-toolbar-action"
          type="button"
          onClick={onAddDocuments}
          disabled={!canUseProjectActions}
          title="Add more source documents to this project"
        >
          <FolderPlus className="h-3.5 w-3.5" />
          <span>Add docs</span>
        </button>

        <span className="workspace-toolbar-separator" />

        <button className="workspace-toolbar-icon" type="button" onClick={onSearch} title="Find in sheet (⌘F)" aria-label="Find in sheet">
          <Search className="h-3.5 w-3.5" />
        </button>
        {onOpenCommandPalette && (
          <button
            className="workspace-cmdk-trigger"
            type="button"
            onClick={onOpenCommandPalette}
            title="Open Command Palette (⌘K)"
          >
            <span>Commands</span>
            <kbd className="workspace-cmdk-kbd">⌘K</kbd>
          </button>
        )}
        <CellLegend />

        <span className="workspace-toolbar-spacer" />

        <button
          className="workspace-toolbar-action"
          type="button"
          onClick={onEstimateCost}
          disabled={!canUseProjectActions || estimatingCost}
          title="Estimate remaining extraction cost"
        >
          {estimatingCost ? (
            <Loader2 className="h-3.5 w-3.5 animate-spin" />
          ) : (
            <Sparkles className="h-3.5 w-3.5" />
          )}
          {estimatingCost ? 'Estimating…' : 'Estimate'}
        </button>
        <button
          className={`workspace-toolbar-action${!rerunDisabled ? ' is-primary-pulse' : ''}`}
          type="button"
          onClick={onRunPendingEdits}
          disabled={rerunDisabled}
          title="Re-extract values from source documents after schema or observation-unit edits"
        >
          <RotateCw className="h-3.5 w-3.5" />
          Re-extract
        </button>
      </div>
      )}
    </div>
  );
}
