import React, { act } from 'react';
import { createRoot } from 'react-dom/client';

(globalThis as unknown as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

jest.mock(
  '@/constants',
  () => ({
    DEFAULT_EXTRACTION_MODEL: 'gemini-3.5-flash-lite',
  }),
  { virtual: true },
);

jest.mock(
  '@/services/api',
  () => ({
    configAPI: { getConfig: jest.fn() },
    loadAPI: {
      addDocuments: jest.fn(),
      processDocuments: jest.fn(),
    },
  }),
  { virtual: true },
);

jest.mock(
  '@/utils/apiKeyStorage',
  () => ({
    getApiKeyForProvider: jest.fn(),
  }),
  { virtual: true },
);

jest.mock(
  '@/components/AdvancedSettings/AdvancedSettingsFields',
  () => ({
    observationUnitFromValue: jest.fn(),
    retrieverIsCustomized: jest.fn(),
    DEFAULT_ADVANCED_SETTINGS: {},
  }),
  { virtual: true },
);

import { configAPI, loadAPI } from '@/services/api';
import type { SchemaData } from '@/types';
import { getApiKeyForProvider } from '@/utils/apiKeyStorage';
import { useAddDocuments } from './useAddDocuments';

describe('useAddDocuments session-switch reset', () => {
  it('clears staged files and notices when sessionId changes', () => {
    const container = document.createElement('div');
    const root = createRoot(container);
    let latest: ReturnType<typeof useAddDocuments> | null = null;

    function Harness({ sessionId }: { sessionId?: string }) {
      latest = useAddDocuments({
        sessionId,
        documents: {
          documents: [{ name: 'existing.pdf', rowCount: 1 }],
          totalDocuments: 1,
          totalRows: 1,
          enrichmentPending: false,
        },
        session: null,
        refresh: jest.fn().mockResolvedValue(undefined),
        setActiveSheet: jest.fn(),
        toast: jest.fn(),
      });
      return null;
    }

    act(() => {
      root.render(<Harness sessionId="session-a" />);
    });

    const newFile = new File(['hello'], 'new-paper.pdf', { type: 'application/pdf' });
    const dupFile = new File(['dup'], 'existing.pdf', { type: 'application/pdf' });

    act(() => {
      latest!.handleAddDocsFilesChange([newFile, dupFile]);
    });

    expect(latest!.addDocsFiles).toHaveLength(1);
    expect(latest!.addDocsFiles[0].name).toBe('new-paper.pdf');
    expect(latest!.addDocsNotice).toContain('Skipped 1 document');

    act(() => {
      root.render(<Harness sessionId="session-b" />);
    });

    expect(latest!.addDocsFiles).toEqual([]);
    expect(latest!.addDocsNotice).toBeNull();
    expect(latest!.addDocsError).toBeNull();
    expect(latest!.addDocsResult).toBeNull();

    act(() => {
      root.unmount();
    });
  });
});

describe('useAddDocuments LLM config resolution', () => {
  beforeEach(() => {
    jest.clearAllMocks();
    (loadAPI.processDocuments as jest.Mock).mockResolvedValue({ status: 'success' });
  });

  function renderHook(schema: SchemaData | null) {
    const container = document.createElement('div');
    const root = createRoot(container);
    let latest: ReturnType<typeof useAddDocuments> | null = null;

    function Harness() {
      latest = useAddDocuments({
        sessionId: 'sess-1',
        documents: null,
        session: null,
        schema,
        refresh: jest.fn().mockResolvedValue(undefined),
        setActiveSheet: jest.fn(),
        toast: jest.fn(),
      });
      return null;
    }

    act(() => {
      root.render(<Harness />);
    });

    return {
      getLatest: () => latest!,
      unmount: () => act(() => root.unmount()),
    };
  }

  it('sends no llm_config when no key exists for the session provider (never guesses openai)', async () => {
    (configAPI.getConfig as jest.Mock).mockResolvedValue({ allow_llm_config: true });
    (getApiKeyForProvider as jest.Mock).mockImplementation(async (provider: string) =>
      provider === 'openai' ? 'wrong-openai-key' : null,
    );

    const schema = {
      query: 'q',
      columns: [],
      llm_configuration: {
        value_extraction_backend: {
          provider: 'gemini',
          model: 'gemini-3.5-flash-lite',
          temperature: 0,
        },
      },
    } as unknown as SchemaData;

    const { getLatest, unmount } = renderHook(schema);
    await act(async () => {
      await getLatest().processAddDocuments();
    });

    expect(getApiKeyForProvider).toHaveBeenCalledWith('gemini');
    expect(getApiKeyForProvider).not.toHaveBeenCalledWith('openai');
    expect(loadAPI.processDocuments).toHaveBeenCalledWith('sess-1', undefined);
    unmount();
  });

  it('attaches BYOK key paired with the session value_extraction_backend when present', async () => {
    (configAPI.getConfig as jest.Mock).mockResolvedValue({ allow_llm_config: true });
    (getApiKeyForProvider as jest.Mock).mockResolvedValue('user-gemini-key');

    const schema = {
      query: 'q',
      columns: [],
      llm_configuration: {
        value_extraction_backend: {
          provider: 'gemini',
          model: 'gemini-3.5-flash-lite',
          temperature: 0.2,
        },
      },
    } as unknown as SchemaData;

    const { getLatest, unmount } = renderHook(schema);
    await act(async () => {
      await getLatest().processAddDocuments();
    });

    expect(loadAPI.processDocuments).toHaveBeenCalledWith('sess-1', {
      provider: 'gemini',
      model: 'gemini-3.5-flash-lite',
      temperature: 0.2,
      api_key: 'user-gemini-key',
    });
    unmount();
  });

  it('sends no llm_config in release mode even if a browser key exists', async () => {
    (configAPI.getConfig as jest.Mock).mockResolvedValue({ allow_llm_config: false });
    (getApiKeyForProvider as jest.Mock).mockResolvedValue('user-gemini-key');

    const schema = {
      query: 'q',
      columns: [],
      llm_configuration: {
        value_extraction_backend: {
          provider: 'gemini',
          model: 'gemini-3.5-flash-lite',
          temperature: 0,
        },
      },
    } as unknown as SchemaData;

    const { getLatest, unmount } = renderHook(schema);
    await act(async () => {
      await getLatest().processAddDocuments();
    });

    expect(getApiKeyForProvider).not.toHaveBeenCalled();
    expect(loadAPI.processDocuments).toHaveBeenCalledWith('sess-1', undefined);
    unmount();
  });

  it('falls back to default Gemini model with BYOK key when imported project has no llm_configuration', async () => {
    (configAPI.getConfig as jest.Mock).mockResolvedValue({ allow_llm_config: true });
    (getApiKeyForProvider as jest.Mock).mockImplementation(async (provider: string) =>
      provider === 'gemini' ? 'user-gemini-key' : 'wrong-openai-key',
    );

    const schema = {
      query: 'q',
      columns: [],
    } as unknown as SchemaData;

    const { getLatest, unmount } = renderHook(schema);
    await act(async () => {
      await getLatest().processAddDocuments();
    });

    expect(getApiKeyForProvider).toHaveBeenCalledWith('gemini');
    expect(getApiKeyForProvider).not.toHaveBeenCalledWith('openai');
    expect(loadAPI.processDocuments).toHaveBeenCalledWith('sess-1', {
      provider: 'gemini',
      model: 'gemini-3.5-flash-lite',
      temperature: 0,
      api_key: 'user-gemini-key',
    });
    unmount();
  });
});
