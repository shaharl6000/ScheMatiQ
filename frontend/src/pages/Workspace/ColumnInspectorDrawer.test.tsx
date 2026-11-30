import React, { act } from 'react';
import { createRoot, type Root } from 'react-dom/client';

import type { ColumnInfo, PaginatedData } from '@/types';
import { schemaAPI } from '@/services/api';
import { ColumnInspectorDrawer } from './ColumnInspectorDrawer';

/**
 * The backend canonicalizes column names on add and rename ("Court Name" ->
 * "Court_Name", display "Court Name"). Follow-up calls and re-extraction must
 * use the canonical key it returns, never the text the user typed.
 */

jest.mock('@/services/api', () => ({
  schemaAPI: {
    addColumn: jest.fn(),
    editColumn: jest.fn(),
  },
}));

const mockToast = jest.fn();
jest.mock('@/components/ui/use-toast', () => ({
  useToast: () => ({ toast: mockToast }),
}));

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const addColumn = schemaAPI.addColumn as jest.Mock;
const editColumn = schemaAPI.editColumn as jest.Mock;

const emptyData = { rows: [], total_count: 0 } as unknown as PaginatedData;

function typeInto(el: HTMLInputElement | HTMLTextAreaElement, value: string) {
  const proto = el instanceof HTMLTextAreaElement ? HTMLTextAreaElement.prototype : HTMLInputElement.prototype;
  const setter = Object.getOwnPropertyDescriptor(proto, 'value')!.set!;
  act(() => {
    setter.call(el, value);
    el.dispatchEvent(new Event('input', { bubbles: true }));
  });
}

function buttonByText(text: string): HTMLButtonElement {
  const button = Array.from(document.querySelectorAll('button')).find((b) => b.textContent?.trim() === text);
  if (!button) throw new Error(`No button with text "${text}"`);
  return button as HTMLButtonElement;
}

async function click(el: HTMLElement) {
  await act(async () => {
    el.click();
  });
}

describe('ColumnInspectorDrawer canonical column names', () => {
  let container: HTMLDivElement;
  let root: Root;

  beforeEach(() => {
    addColumn.mockReset();
    editColumn.mockReset();
    mockToast.mockReset();
    container = document.createElement('div');
    document.body.appendChild(container);
    root = createRoot(container);
  });

  afterEach(() => {
    act(() => {
      root.unmount();
    });
    container.remove();
  });

  const draw = (node: React.ReactElement) => {
    // root.render is react-dom's, not Testing Library's; the rule only matches the name.
    // eslint-disable-next-line testing-library/no-unnecessary-act
    act(() => {
      root.render(node);
    });
  };

  it('uses the canonical name from add-column for the value-kind edit and re-extraction', async () => {
    addColumn.mockResolvedValue({ status: 'success', message: 'ok', column: { name: 'Court_Name' } });
    editColumn.mockResolvedValue({ status: 'success', message: 'ok' });
    const onSaved = jest.fn();
    const onSaveAndReextract = jest.fn();

    draw(
      <ColumnInspectorDrawer
        open
        mode="create"
        column={null}
        sessionId="s1"
        data={emptyData}
        onOpenChange={() => {}}
        onSaved={onSaved}
        onSaveAndReextract={onSaveAndReextract}
      />,
    );

    typeInto(document.getElementById('col-inspector-name') as HTMLInputElement, 'Court Name');
    typeInto(document.getElementById('col-inspector-def') as HTMLTextAreaElement, 'The court that decided the case.');
    await click(buttonByText('Identifier'));
    await click(buttonByText('Save & Re-extract'));

    expect(addColumn).toHaveBeenCalledWith('s1', expect.objectContaining({ name: 'Court Name' }));
    expect(editColumn).toHaveBeenCalledWith('s1', expect.objectContaining({ old_name: 'Court_Name', value_kind: 'identifier' }));
    expect(onSaved).toHaveBeenCalledWith('Court_Name', true);
    expect(onSaveAndReextract).toHaveBeenCalledWith('Court_Name');
  });

  it('reports a failed value-kind edit instead of swallowing it', async () => {
    addColumn.mockResolvedValue({ status: 'success', message: 'ok', column: { name: 'Court_Name' } });
    editColumn.mockRejectedValue({ response: { data: { detail: 'Column not found' } } });

    draw(
      <ColumnInspectorDrawer
        open
        mode="create"
        column={null}
        sessionId="s1"
        data={emptyData}
        onOpenChange={() => {}}
        onSaved={() => {}}
        onSaveAndReextract={() => {}}
      />,
    );

    typeInto(document.getElementById('col-inspector-name') as HTMLInputElement, 'Court Name');
    typeInto(document.getElementById('col-inspector-def') as HTMLTextAreaElement, 'The court.');
    await click(buttonByText('Number'));
    await click(buttonByText('Save'));

    expect(mockToast).toHaveBeenCalledWith(
      expect.objectContaining({ title: 'Column added, but its value kind was not saved', variant: 'destructive' }),
    );
  });

  it('re-extracts a renamed column under its canonical name', async () => {
    const column = { name: 'court', definition: 'Court.', value_kind: 'free_text' } as unknown as ColumnInfo;
    editColumn.mockResolvedValue({
      status: 'success',
      message: 'ok',
      columns: [{ name: 'Deciding_Court', display_name: 'Deciding Court' }],
    });
    const onSaveAndReextract = jest.fn();

    draw(
      <ColumnInspectorDrawer
        open
        mode="edit"
        column={column}
        sessionId="s1"
        data={emptyData}
        onOpenChange={() => {}}
        onSaved={() => {}}
        onSaveAndReextract={onSaveAndReextract}
      />,
    );

    typeInto(document.getElementById('col-inspector-name') as HTMLInputElement, 'Deciding Court');
    await click(buttonByText('Save & Re-extract'));

    expect(editColumn).toHaveBeenCalledWith('s1', expect.objectContaining({ old_name: 'court', new_name: 'Deciding Court' }));
    expect(onSaveAndReextract).toHaveBeenCalledWith('Deciding_Court');
  });
});
