import fs from 'fs';
import path from 'path';
import React, { act } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { MemoryRouter } from 'react-router-dom';

import { getStartHubFontScale, StartHub } from './StartHub';

const mockGetConfig = jest.fn();
const mockGetDatasets = jest.fn();
const mockGetConfiguredProviders = jest.fn();

jest.mock('@/components/ui/use-toast', () => ({
  useToast: () => ({ toast: jest.fn() }),
}));

jest.mock('@/services/api', () => ({
  __esModule: true,
  configAPI: {
    getConfig: (...args: unknown[]) => mockGetConfig(...args),
  },
  cloudAPI: {
    getDatasets: (...args: unknown[]) => mockGetDatasets(...args),
  },
  loadAPI: {
    addDocuments: jest.fn(),
  },
  schematiqAPI: {
    configure: jest.fn(),
    run: jest.fn(),
    estimateCostPreview: jest.fn(),
  },
}));

jest.mock('@/utils/apiKeyStorage', () => ({
  getConfiguredProviders: (...args: unknown[]) => mockGetConfiguredProviders(...args),
}));

describe('getStartHubFontScale', () => {
  it('keeps full hero scale for empty and short questions', () => {
    expect(getStartHubFontScale('')).toBe(1);
    expect(getStartHubFontScale('   ')).toBe(1);
    expect(getStartHubFontScale('asylum outcomes')).toBe(1);
    expect(getStartHubFontScale('a'.repeat(20))).toBe(1);
  });

  it('shrinks monotonically as the question grows longer', () => {
    const lengths = [20, 35, 60, 110, 180, 280, 380];
    const scales = lengths.map((len) => getStartHubFontScale('a'.repeat(len)));
    for (let i = 1; i < scales.length; i += 1) {
      expect(scales[i]).toBeLessThan(scales[i - 1]);
    }
  });

  it('clamps at the minimum scale for very long pasted questions', () => {
    const longScale = getStartHubFontScale('a'.repeat(380));
    const hugeScale = getStartHubFontScale('a'.repeat(2000));
    expect(longScale).toBeCloseTo(0.34, 3);
    expect(hugeScale).toBe(longScale);
  });
});

describe('StartHub dynamic sentence font scaling', () => {
  let container: HTMLDivElement;
  let root: Root;

  beforeEach(() => {
    (globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
    mockGetConfig.mockResolvedValue({
      server_has_api_keys: true,
      developer_mode: false,
      allow_llm_config: false,
      data_collection_enabled: false,
    });
    mockGetDatasets.mockResolvedValue([]);
    mockGetConfiguredProviders.mockResolvedValue([]);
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

  it('updates --starthub-font-scale on input and resets when cleared', async () => {
    await act(async () => {
      root.render(
        <MemoryRouter>
          <StartHub onCreated={jest.fn()} />
        </MemoryRouter>,
      );
    });

    const heading = container.querySelector<HTMLHeadingElement>('.starthub-sentence');
    const textbox = container.querySelector<HTMLSpanElement>('[role="textbox"]');
    expect(heading).not.toBeNull();
    expect(textbox).not.toBeNull();
    expect(heading!.style.getPropertyValue('--starthub-font-scale')).toBe('1');
    expect(heading!.getAttribute('data-stacked')).toBeNull();

    const longQuestion =
      'Do federal judges appointed by different Presidents (Trump vs. other Republican vs. Democratic) ' +
      'differ in their voting tendencies on immigration injunction cases? Do Trump-appointed judges ' +
      'tend to be more supportive of Trump administration immigration policies?';

    await act(async () => {
      textbox!.textContent = longQuestion;
      textbox!.dispatchEvent(new Event('input', { bubbles: true }));
    });

    const scaledValue = Number(heading!.style.getPropertyValue('--starthub-font-scale'));
    expect(scaledValue).toBeCloseTo(getStartHubFontScale(longQuestion), 3);
    expect(scaledValue).toBeLessThan(0.4);
    expect(heading!.getAttribute('data-stacked')).toBe('true');

    await act(async () => {
      textbox!.textContent = '';
      textbox!.dispatchEvent(new Event('input', { bubbles: true }));
    });

    expect(heading!.style.getPropertyValue('--starthub-font-scale')).toBe('1');
    expect(heading!.getAttribute('data-stacked')).toBeNull();
  });

  it('prevents horizontal overflow and scales hero sentence down on narrow mobile viewports', () => {
    const css = fs.readFileSync(path.join(__dirname, 'Workspace.css'), 'utf8');
    const startHubRule = css.match(/\.workspace-start-hub\s*\{([\s\S]*?)\n\}/);
    expect(startHubRule).not.toBeNull();
    expect(startHubRule![1]).toContain('overflow-x: hidden;');

    expect(css).toMatch(/@media\s*\(max-width:\s*520px\)\s*\{[\s\S]*?--starthub-hero-size:\s*clamp\(16px,\s*5\.5vw,\s*1\.75rem\)/);
  });
});
