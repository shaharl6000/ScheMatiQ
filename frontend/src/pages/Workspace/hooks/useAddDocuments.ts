import { useCallback, useEffect, useMemo, useState } from 'react';

import { DEFAULT_EXTRACTION_MODEL } from '@/constants';
import { cloudAPI, configAPI, loadAPI } from '@/services/api';
import type { DocumentUploadResult, SchemaData, VisualizationSession } from '@/types';
import type { DocumentListResponse } from '@/types/unit';
import { getApiKeyForProvider } from '@/utils/apiKeyStorage';

import type { SheetId } from '../types';
import { describeRequestError } from '../helpers';

const normalizeDocName = (s: string) => s.trim().toLowerCase();
const stripDocExt = (s: string) => s.replace(/\.[^.\\/]+$/, '');

type UseAddDocumentsOptions = {
  sessionId?: string;
  documents: DocumentListResponse | null;
  session: VisualizationSession | null;
  schema?: SchemaData | null;
  refresh: (options?: { silent?: boolean }) => Promise<void>;
  setActiveSheet: (sheet: SheetId) => void;
  toast: (props: {
    title: string;
    description?: string;
    variant?: 'default' | 'destructive';
    duration?: number;
  }) => void;
};

// Owns the "add more documents" upload queue and processing flow on the Documents sheet.
// Parent: Workspace (index.tsx).
export function useAddDocuments({
  sessionId,
  documents,
  session,
  schema,
  refresh,
  setActiveSheet,
  toast,
}: UseAddDocumentsOptions) {
  const [addDocsFiles, setAddDocsFiles] = useState<File[]>([]);
  const [addDocsUploading, setAddDocsUploading] = useState(false);
  const [addDocsProcessing, setAddDocsProcessing] = useState(false);
  const [addDocsResult, setAddDocsResult] = useState<DocumentUploadResult | null>(null);
  const [addDocsError, setAddDocsError] = useState<string | null>(null);
  const [addDocsNotice, setAddDocsNotice] = useState<string | null>(null);

  useEffect(() => {
    setAddDocsFiles([]);
    setAddDocsUploading(false);
    setAddDocsProcessing(false);
    setAddDocsResult(null);
    setAddDocsError(null);
    setAddDocsNotice(null);
  }, [sessionId]);

  // Everything already in this project. Two sources, unioned:
  //  - documents.documents: documents that already have extracted rows. This is
  //    authoritative for a loaded/saved project, where the source files may no
  //    longer be "available" for preview but the document is still in the table.
  //  - session.metadata.uploaded_documents: documents uploaded this session that
  //    may not have been processed into rows yet.
  const existingDocs = useMemo(() => {
    const map = new Map<string, { name: string; label: string; status?: string }>();
    for (const d of documents?.documents ?? []) {
      const key = normalizeDocName(d.name);
      if (!map.has(key)) {
        map.set(key, {
          name: d.name,
          label: d.name,
          status: d.rowCount ? `${d.rowCount} row${d.rowCount === 1 ? '' : 's'}` : undefined,
        });
      }
    }
    const meta = session?.metadata?.document_metadata;
    for (const doc of session?.metadata?.uploaded_documents ?? []) {
      const label = meta?.[doc]?.original_filename || doc;
      const key = normalizeDocName(label);
      const status = meta?.[doc]?.extraction_status;
      const existing = map.get(key);
      if (existing) {
        if (status && !existing.status) existing.status = status;
      } else {
        map.set(key, { name: doc, label, status });
      }
    }
    return Array.from(map.values());
  }, [documents, session]);

  const existingDocNames = useMemo(() => {
    const names = new Set<string>();
    for (const d of existingDocs) {
      names.add(normalizeDocName(d.label));
      names.add(normalizeDocName(d.name));
      names.add(normalizeDocName(stripDocExt(d.label)));
      names.add(normalizeDocName(stripDocExt(d.name)));
    }
    return names;
  }, [existingDocs]);

  // Step 1: upload extra documents into the session's pending queue.
  const uploadAddDocuments = useCallback(async () => {
    if (!sessionId || addDocsFiles.length === 0 || addDocsUploading) return;
    setAddDocsUploading(true);
    setAddDocsError(null);
    setAddDocsNotice(null);
    try {
      const result = await loadAPI.addDocuments(sessionId, addDocsFiles);
      setAddDocsResult(result);
      setAddDocsFiles([]);
      await refresh({ silent: true });
    } catch (err: any) {
      const detail = err?.response?.data?.detail;
      const message =
        detail && typeof detail === 'object' && Array.isArray(detail.errors)
          ? detail.errors.join('\n')
          : typeof detail === 'string'
            ? detail
            : err?.message || 'Failed to upload documents';
      setAddDocsError(message);
    } finally {
      setAddDocsUploading(false);
    }
  }, [addDocsFiles, addDocsUploading, refresh, sessionId]);

  // Step 2: extract the queued documents with the existing schema.
  // Mirrors useReextraction: do NOT guess a provider/model from localStorage
  // (which previously picked available[0], e.g. OpenAI, even for Gemini
  // sessions). By default, send no llm_config so the backend resolves the
  // session's own saved value_extraction_backend. Only attach a BYOK key when
  // allow_llm_config is enabled AND we hold a key for the project's *own*
  // configured provider (paired with that same provider/model).
  const processAddDocuments = useCallback(async () => {
    if (!sessionId || addDocsProcessing) return;
    setAddDocsProcessing(true);
    setAddDocsError(null);
    try {
      let llmConfig: Record<string, unknown> | undefined;
      try {
        const cfg = await configAPI.getConfig().catch(() => null);
        if (cfg?.allow_llm_config) {
          const backend = schema?.llm_configuration?.value_extraction_backend;
          const configuredProvider = backend?.provider;
          const provider =
            configuredProvider === 'openai' ||
            configuredProvider === 'gemini' ||
            configuredProvider === 'together'
              ? configuredProvider
              : !backend
                ? 'gemini'
                : null;
          if (provider) {
            const apiKey = await getApiKeyForProvider(provider);
            if (apiKey) {
              llmConfig = {
                provider,
                model: backend?.model || DEFAULT_EXTRACTION_MODEL,
                temperature: backend?.temperature ?? 0,
                api_key: apiKey,
              };
            }
          }
        }
      } catch {
        // Non-fatal: fall through with no llm_config and let the server
        // resolve provider/model/key from its own saved config or env.
      }

      await loadAPI.processDocuments(sessionId, llmConfig);
      setAddDocsResult(null);
      setActiveSheet('data');
      toast({
        title: 'Processing new documents',
        description: 'New rows will appear in the table as they are extracted.',
        duration: 4000,
      });
      await refresh({ silent: true });
    } catch (err: any) {
      const { message } = describeRequestError(err, 'Failed to start processing');
      setAddDocsError(message);
    } finally {
      setAddDocsProcessing(false);
    }
  }, [addDocsProcessing, refresh, schema, sessionId, setActiveSheet, toast]);

  // Reject files whose name already exists in the project so an already-extracted
  // source is never uploaded and re-processed. Matches on the full name and on the
  // extension-stripped base name (a loaded project may store the document without
  // its original extension). Also de-dupes repeated names within a selection.
  // Client-side guard; the backend remains the source of truth.
  const handleAddDocsFilesChange = useCallback((incoming: File[]) => {
    const seen = new Set<string>();
    const accepted: File[] = [];
    const skipped: string[] = [];
    for (const file of incoming) {
      const key = normalizeDocName(file.name);
      const baseKey = normalizeDocName(stripDocExt(file.name));
      if (existingDocNames.has(key) || existingDocNames.has(baseKey)) {
        skipped.push(file.name);
        continue;
      }
      if (seen.has(key)) continue;
      seen.add(key);
      accepted.push(file);
    }
    setAddDocsFiles(accepted);
    setAddDocsNotice(
      skipped.length > 0
        ? `Skipped ${skipped.length} document${skipped.length !== 1 ? 's' : ''} already in this project (already extracted, not re-processed): ${Array.from(new Set(skipped)).join(', ')}`
        : null,
    );
  }, [existingDocNames]);

  const addCloudDocuments = useCallback(async (dataset: string, files: string[]) => {
    if (!sessionId || files.length === 0) return;
    setAddDocsError(null);
    setAddDocsNotice(null);
    try {
      const result = await cloudAPI.addCloudDocuments(sessionId, dataset, files);
      const added = result.added_files ?? [];
      if (added.length > 0) {
        setAddDocsResult({
          status: result.status || 'success',
          message: result.message || `Added ${added.length} cloud document(s).`,
          uploaded_files: added,
          warnings: [],
          documents_directory: result.documents_directory || '',
          document_extraction: result.document_extraction,
          failed_files: result.failed_files,
          errors: result.errors ?? null,
        });
      }
      await refresh({ silent: true });
    } catch (err: any) {
      const { message } = describeRequestError(err, 'Failed to add cloud documents');
      setAddDocsError(message);
      throw err;
    }
  }, [refresh, sessionId]);

  const addDocsPending = (addDocsResult?.uploaded_files?.length ?? 0) > 0;

  return {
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
  };
}
