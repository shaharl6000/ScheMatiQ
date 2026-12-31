const mockPost = jest.fn();

jest.mock('axios', () => ({
  __esModule: true,
  default: {
    create: () => ({
      post: (...args: unknown[]) => mockPost(...args),
      get: jest.fn(),
      put: jest.fn(),
      delete: jest.fn(),
      patch: jest.fn(),
      interceptors: {
        request: { use: jest.fn() },
        response: { use: jest.fn() },
      },
    }),
  },
}));

import { chunkUploadFiles, loadAPI } from './api';

function makeFile(name: string, size: number): File {
  const file = new File(['x'], name);
  Object.defineProperty(file, 'size', { value: size });
  return file;
}

describe('chunkUploadFiles', () => {
  it('returns empty array for empty input and a single chunk for small uploads', () => {
    expect(chunkUploadFiles([])).toEqual([]);

    const smallPdfs = [
      makeFile('a.pdf', 1_000_000),
      makeFile('b.pdf', 1_000_000),
      makeFile('c.pdf', 1_000_000),
    ];
    expect(chunkUploadFiles(smallPdfs)).toHaveLength(1);
  });

  it('caps convertible files (PDF/office) at 5 per chunk and total bytes at 40 MB', () => {
    const pdfs = Array.from({ length: 65 }, (_, i) => makeFile(`paper_${i}.pdf`, 1_800_000));
    const chunks = chunkUploadFiles(pdfs);
    expect(chunks).toHaveLength(13);
    chunks.forEach((chunk) => {
      expect(chunk.length).toBeLessThanOrEqual(5);
      const totalBytes = chunk.reduce((s, f) => s + f.size, 0);
      expect(totalBytes).toBeLessThanOrEqual(40 * 1024 * 1024);
    });

    // Two 24 MB PDFs split into two chunks because 48 MB > 40 MB.
    const bigPdfs = [makeFile('big1.pdf', 24 * 1024 * 1024), makeFile('big2.pdf', 24 * 1024 * 1024)];
    expect(chunkUploadFiles(bigPdfs)).toHaveLength(2);
  });

  it('packs up to 50 small plain-text files per chunk', () => {
    const txts = Array.from({ length: 120 }, (_, i) => makeFile(`doc_${i}.txt`, 10_000));
    const chunks = chunkUploadFiles(txts);
    expect(chunks.map((c) => c.length)).toEqual([50, 50, 20]);
  });
});

describe('loadAPI.addDocuments chunking', () => {
  beforeEach(() => {
    mockPost.mockReset();
  });

  it('merges results across chunks and stops early when remaining_slots hits 0', async () => {
    mockPost.mockResolvedValueOnce({
      data: {
        status: 'success',
        message: 'ok',
        uploaded_files: ['p0.txt', 'p1.txt', 'p2.txt', 'p3.txt', 'p4.txt'],
        warnings: [],
        documents_directory: '/data/s1/documents',
        document_extraction: { 'p0.txt': { extraction_method: 'pdf' } },
        remaining_slots: 0,
      },
    });

    const files = Array.from({ length: 12 }, (_, i) => makeFile(`p${i}.pdf`, 1_000_000));
    const result = await loadAPI.addDocuments('s1', files, false);

    // Stopped after chunk 1 because remaining_slots === 0 (never sent chunks 2 or 3).
    expect(mockPost).toHaveBeenCalledTimes(1);
    expect(result.uploaded_files).toHaveLength(5);
    expect(result.limit_applied).toBe(true);
    expect(result.warnings.some((w) => w.includes('7 additional files'))).toBe(true);
  });

  it('continues past an all-failed chunk (400 with failed_files) when other chunks succeed', async () => {
    mockPost
      .mockResolvedValueOnce({
        data: {
          status: 'success',
          message: 'ok',
          uploaded_files: ['good0.txt', 'good1.txt', 'good2.txt', 'good3.txt', 'good4.txt'],
          warnings: [],
          documents_directory: '/data/s2/documents',
          document_extraction: {},
          remaining_slots: 100,
        },
      })
      .mockRejectedValueOnce({
        response: {
          status: 400,
          data: {
            detail: {
              errors: ['Corrupt PDF'],
              warnings: [],
              failed_files: [{ filename: 'bad.pdf', status: 'failed: corrupt' }],
            },
          },
        },
      });

    const files = Array.from({ length: 6 }, (_, i) =>
      makeFile(i < 5 ? `good${i}.pdf` : 'bad.pdf', 1_000_000)
    );
    const result = await loadAPI.addDocuments('s2', files, false);

    expect(mockPost).toHaveBeenCalledTimes(2);
    expect(result.uploaded_files).toHaveLength(5);
    expect(result.failed_files).toEqual([{ filename: 'bad.pdf', status: 'failed: corrupt' }]);
  });

  it('rethrows when every chunk fails with 0 uploaded files', async () => {
    const err400 = {
      response: {
        status: 400,
        data: {
          detail: {
            errors: ['Corrupt PDF'],
            warnings: [],
            failed_files: [{ filename: 'bad.pdf', status: 'failed: corrupt' }],
          },
        },
      },
    };
    mockPost.mockRejectedValue(err400);

    const files = Array.from({ length: 6 }, (_, i) => makeFile(`bad${i}.pdf`, 1_000_000));
    await expect(loadAPI.addDocuments('s3', files, false)).rejects.toBe(err400);
    expect(mockPost).toHaveBeenCalledTimes(2);
  });
});
