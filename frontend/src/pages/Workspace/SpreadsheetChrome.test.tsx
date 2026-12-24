import fs from 'fs';
import path from 'path';
import React, { act } from 'react';
import { createRoot, type Root } from 'react-dom/client';

import { SpreadsheetChrome } from './SpreadsheetChrome';

jest.mock('@/components/ui/use-toast', () => ({
  useToast: () => ({ toast: jest.fn() }),
}));

jest.mock('@/services/api', () => ({
  __esModule: true,
  cloudAPI: {
    getTemplates: jest.fn().mockResolvedValue([]),
    loadTemplate: jest.fn(),
  },
  loadAPI: {
    getSession: jest.fn(),
  },
}));

describe('SpreadsheetChrome minimal (Start Hub) header', () => {
  let container: HTMLDivElement;
  let root: Root;

  beforeEach(() => {
    (globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
    container = document.createElement('div');
    document.body.appendChild(container);
    root = createRoot(container);
  });

  afterEach(async () => {
    await act(async () => {
      root.unmount();
    });
    container.remove();
  });

  const noop = () => {};

  it('renders the brand name and all 7 top-right navigation buttons in minimal mode', async () => {
    await act(async () => {
      root.render(
        <SpreadsheetChrome
          projectTitle=""
          sessionStatus=""
          canUseProjectActions={false}
          displayOptions={{
            fontFamily: 'Inter',
            fontSize: 13,
            bold: false,
            italic: false,
            underline: false,
            strikethrough: false,
            align: 'left',
          }}
          onNewProject={noop}
          onImportProject={noop}
          onOpenClassic={noop}
          onProjectDetails={noop}
          onRefresh={noop}
          onPrint={noop}
          onExport={noop}
          onSaveProject={noop}
          onSaveProjectWithDocs={noop}
          onHome={noop}
          onSearch={noop}
          onUndo={noop}
          onRedo={noop}
          onEstimateCost={noop}
          onOpenChat={noop}
          onSplitView={noop}
          onCycleRowDensity={noop}
          onSelectRowDensity={noop}
          onKeyboardShortcuts={noop}
          onRunPendingEdits={noop}
          onAddDocuments={noop}
          onApplyFormat={noop}
          onReportIssue={noop}
          onCite={noop}
          rerunDisabled={true}
          minimalChrome={true}
        />,
      );
    });

    const chrome = container.querySelector('.workspace-chrome');
    expect(chrome?.getAttribute('data-minimal')).toBe('true');

    const brandName = container.querySelector('.workspace-file-mark-name');
    expect(brandName?.textContent).toBe('ScheMatiQ');

    const expectedLabels = [
      'Open recent or import project',
      'Report an issue',
      'Demonstration video',
      'arXiv paper',
      'Cite ScheMatiQ',
      'Code on GitHub',
      'Twitter / X',
    ];
    for (const label of expectedLabels) {
      expect(container.querySelector(`[aria-label="${label}"]`)).not.toBeNull();
    }

    const arxivLink = container.querySelector<HTMLAnchorElement>('[aria-label="arXiv paper"]');
    expect(arxivLink?.getAttribute('href')).toBe('https://arxiv.org/abs/2604.09237');
  });

  it('keeps minimal-chrome brand name and top-right links visible on mobile in Workspace.css', () => {
    const css = fs.readFileSync(path.join(__dirname, 'Workspace.css'), 'utf8');
    const mobileBlockMatch = css.match(/@media\s*\(max-width:\s*900px\)\s*\{([\s\S]*?)\n\}/);
    expect(mobileBlockMatch).not.toBeNull();

    const mobileBlock = mobileBlockMatch![1];
    // Unscoped `.workspace-chrome-links { display: none }` hid all 7 top-right
    // buttons on the Start Hub home screen on phones; mobile hiding must stay
    // scoped to non-minimal (open-project) chrome only.
    expect(mobileBlock).not.toMatch(/(?:^|\n)\s*\.workspace-chrome-links\s*\{/);
    expect(mobileBlock).not.toMatch(/(?:^|\n)\s*\.workspace-file-mark-name\s*\{/);
    expect(mobileBlock).toContain('.workspace-chrome:not([data-minimal="true"]) .workspace-chrome-links');
    expect(mobileBlock).toContain('.workspace-chrome:not([data-minimal="true"]) .workspace-file-mark-name');
  });
});
