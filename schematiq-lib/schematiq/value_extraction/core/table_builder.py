"""Table building orchestration for value extraction."""
from __future__ import annotations

import contextvars
import json
import os
import time
import shutil
import traceback
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, as_completed, wait
from tqdm import tqdm

from schematiq.core.schema import Schema
from schematiq.core.llm_backends import LLMInterface
from schematiq.core.results import SkippedDocument
from schematiq.core.network_resilience import recover_from_transient_error
from schematiq.core.config import config as lib_config
from schematiq.value_extraction.config.messages import skipped_summary, DEFAULT_SKIP_REASON, NO_KNOWN_UNITS

from .paper_processor import (
    PaperProcessor,
    OnValueExtractedCallback,
    OnUnitRowWrittenCallback,
    OnWarningCallback,
)
from .row_manager import RowDataManager
from .llm_cache import LLMCache
from ..config.constants import DEFAULT_MAX_NEW_TOKENS, DEFAULT_MAX_WORKERS


def _paper_figures_dir(source_dir: Path, paper: Path) -> Optional[Path]:
    """The paper's figures directory, or None for a text-only run.

    ENABLE_FIGURE_EXTRACTION=false (the backend's Docling switch) also keeps
    figures already on disk and uploaded images out of extraction.
    """
    if os.environ.get("ENABLE_FIGURE_EXTRACTION", "true").strip().lower() not in {"1", "true", "yes"}:
        return None
    return source_dir / "figures" / paper.stem


# Type alias for the should_stop callback
ShouldStopCallback = Callable[[], bool]


class TableBuilder:
    """Orchestrates the table building process."""

    def __init__(self, llm: LLMInterface, retriever=None, cache: LLMCache = None,
                 on_value_extracted: Optional[OnValueExtractedCallback] = None,
                 on_unit_row_written: Optional[OnUnitRowWrittenCallback] = None,
                 should_stop: Optional[ShouldStopCallback] = None,
                 on_warning: Optional[OnWarningCallback] = None,
                 on_document_started: Optional[Callable[[str, int], None]] = None,
                 write_skip_rationale_artifact: Optional[bool] = None,
                 reference_context: Optional[str] = None):
        self.llm = llm
        self.retriever = retriever
        self.cache = cache or LLMCache()
        self.on_value_extracted = on_value_extracted
        self.on_unit_row_written = on_unit_row_written
        self.should_stop = should_stop
        self.on_warning = on_warning
        self.on_document_started = on_document_started
        self._write_skip_rationale_artifact = (
            write_skip_rationale_artifact
            if write_skip_rationale_artifact is not None
            else lib_config.write_artifacts
        )
        # Pass should_stop and on_warning to PaperProcessor for fine-grained stop checking and warning reporting
        self.paper_processor = PaperProcessor(llm, self.cache, retriever, on_value_extracted, should_stop, on_warning, reference_context=reference_context)
        self.row_manager = RowDataManager()
        self._stopped = False  # Track if we stopped early
        self._skipped_documents: List[SkippedDocument] = []

    def get_suggested_values(self, threshold: int = 2) -> Dict[str, Dict[str, Any]]:
        """Get suggested values that meet the threshold from PaperProcessor."""
        return self.paper_processor.get_suggested_values(threshold)

    def get_all_suggested_values(self) -> Dict[str, Dict[str, Any]]:
        """Get all suggested values regardless of threshold."""
        return self.paper_processor.get_all_suggested_values()

    def get_skipped_documents(self) -> List[str]:
        """Document stems skipped due to no observation units (names only, backward compatible)."""
        return [entry.document for entry in self._skipped_documents]

    def get_skipped_documents_with_reasons(self) -> List[Dict[str, str]]:
        """Skipped documents with human-readable reasons (often LLM ``notes``)."""
        return [entry.to_dict for entry in self._skipped_documents]

    def clear_skipped_documents(self) -> None:
        """Clear the list of skipped documents."""
        self._skipped_documents = []

    def _report_skipped_documents_summary(self, output_path: Optional[Path]) -> None:
        """Report summary of documents skipped due to no observation units found.

        Prints to console and sends via on_warning callback for UI display.
        """
        if not self._skipped_documents:
            return

        count = len(self._skipped_documents)

        # Console summary
        print(f"\n⚠️  {count} document(s) skipped - no observation units found:")
        for entry in self._skipped_documents:
            doc = entry.document
            reason = entry.reason or ""
            print(f"    • {doc}")
            if reason:
                # Indent rationale for readability (may be multi-sentence)
                first_line = reason.replace("\n", " ").strip()
                preview = first_line if len(first_line) <= 320 else first_line[:317] + "..."
                print(f"      └─ {preview}")

        names = [e.document for e in self._skipped_documents]

        # Persist full reasons next to extracted JSONL (opt-in: e.g. developer mode in backend)
        if self._write_skip_rationale_artifact and output_path is not None:
            artifact = output_path.parent / "skipped_no_observation_units.json"
            try:
                artifact.write_text(
                    json.dumps([e.to_dict for e in self._skipped_documents], indent=2, ensure_ascii=False),
                    encoding="utf-8",
                )
                print(f"\n📄 Wrote skip rationale details → {artifact.resolve()}")
            except OSError as exc:
                print(f"⚠️  Could not write {artifact}: {exc}")

        # Send via callback for UI display
        if self.on_warning:
            summary_message = skipped_summary(count, names)
            try:
                self.on_warning("_extraction_summary", "no_observation_units", summary_message)
            except Exception as e:
                print(f"⚠️  Warning callback error: {e}")
    
    def _is_system_file(self, filename: str) -> bool:
        """Check if a filename is a system file that should be skipped."""
        system_files = {'.DS_Store', '._.DS_Store', 'Thumbs.db', '.gitkeep', '.gitignore'}
        if filename in system_files:
            return True
        # Skip hidden files (starting with .)
        if filename.startswith('.'):
            return True
        return False

    def _load_schema(self, schema_path: Path) -> Schema:
        """Load schema from JSON file, including observation_unit if present."""
        data = json.loads(schema_path.read_text(encoding="utf-8"))
        return Schema.from_dict(data)
    
    def _load_existing_data(self, output_path: Path, papers_by_row: Dict[str, List[Path]]) -> tuple[Dict[str, Dict[str, Any]], Set[str], Set[str]]:
        """Load existing data for resume mode."""
        existing_rows: Dict[str, Dict[str, Any]] = {}
        processed_papers: Set[str] = set()
        completed_rows: Set[str] = set()
        
        if not output_path.exists():
            return existing_rows, processed_papers, completed_rows
        
        print("🔄 Loading existing data for resume...")
        try:
            with output_path.open(encoding="utf-8") as f_prev:
                for line_num, line in enumerate(f_prev, 1):
                    if line.strip():
                        try:
                            row_data = json.loads(line)
                            row_name = row_data.get("_row_name")
                            if row_name:
                                existing_rows[row_name] = row_data
                                # Track all papers that contributed to this row
                                papers = row_data.get("_papers", [])
                                processed_papers.update(papers)
                                
                                # Check if this row is complete (has data for all expected papers)
                                expected_papers_for_row = {p.stem for p in papers_by_row.get(row_name, [])}
                                if self.row_manager.validate_row_completion(row_data, expected_papers_for_row):
                                    completed_rows.add(row_name)
                        except json.JSONDecodeError as e:
                            print(f"⚠️  Skipping invalid JSON line {line_num}: {e}")
        except Exception as e:
            print(f"⚠️  Error reading existing file: {e}")
            # If we can't read the existing file safely, don't use resume mode
            existing_rows.clear()
            processed_papers.clear()
            completed_rows.clear()
        
        print(f"🔄 Loaded {len(existing_rows)} existing rows, {len(processed_papers)} papers already processed")
        print(f"🔄 {len(completed_rows)} rows are complete, {len(existing_rows) - len(completed_rows)} rows may need updates")
        
        return existing_rows, processed_papers, completed_rows
    
    @staticmethod
    def _progress_path(output_path: Path) -> Path:
        """Per-run record of finished documents, used to resume an interrupted run."""
        return output_path.with_name(f"{output_path.stem}_progress.jsonl")

    def _prepare_progress(self, output_path: Path, resume: bool) -> Set[str]:
        """Return the names of documents a previous run already finished.

        Without resume, any old progress record is discarded. With resume, rows
        in output_path that belong to a document not recorded as finished (it
        was interrupted mid-write) are dropped so the document can be redone
        without duplicates, and the skip records of finished documents are
        restored so the final skip report stays complete.
        """
        progress_path = self._progress_path(output_path)
        if not resume:
            progress_path.unlink(missing_ok=True)
            return set()

        done: Set[str] = set()
        if progress_path.exists():
            with progress_path.open(encoding="utf-8") as f:
                for line in f:
                    try:
                        entry = json.loads(line)
                    except json.JSONDecodeError:
                        continue  # torn last line from a crash
                    name = entry.get("paper")
                    if not name or name in done:
                        continue
                    done.add(name)
                    skip = entry.get("skip")
                    if skip:
                        self._skipped_documents.append(SkippedDocument(**skip))

        if output_path.exists():
            kept, dropped = [], 0
            with output_path.open(encoding="utf-8") as f:
                for line in f:
                    if not line.strip():
                        continue
                    try:
                        row = json.loads(line)
                    except json.JSONDecodeError:
                        dropped += 1
                        continue
                    papers = row.get("_papers") or []
                    if papers and all(p in done for p in papers):
                        kept.append(line if line.endswith("\n") else line + "\n")
                    else:
                        dropped += 1
            if dropped:
                tmp = output_path.with_name(output_path.name + ".tmp")
                tmp.write_text("".join(kept), encoding="utf-8")
                os.replace(tmp, output_path)
                print(f"🔄 Resume: dropped {dropped} row(s) of unfinished documents; they will be redone")
        return done

    def _mark_paper_done(self, output_path: Path, paper: Path,
                         skip: Optional[SkippedDocument]) -> None:
        """Record that paper is fully extracted (its rows are already written)."""
        entry = {"paper": paper.name, "skip": None}
        if skip is not None:
            entry["skip"] = {"document": skip.document, "reason": skip.reason}
        try:
            with self._progress_path(output_path).open("a", encoding="utf-8") as f:
                f.write(json.dumps(entry, ensure_ascii=False) + "\n")
                f.flush()
                os.fsync(f.fileno())
        except OSError as e:
            print(f"  ⚠️ Could not record progress for {paper.name}: {e}")

    def _create_metadata(self, schema: Schema, docs_directory: Path) -> Dict[str, Any]:
        """Create metadata for row output."""
        return {
            "query": schema.query,
            "retriever": {
                "type": self.retriever.__class__.__name__ if self.retriever else None,
                "model": getattr(self.retriever, 'model_name', None) if self.retriever else None
            },
            "backend": {
                "type": self.llm.__class__.__name__,
                "model": getattr(self.llm, 'model', None),
                "temperature": getattr(self.llm, 'temperature', None),
                "max_output_tokens": getattr(self.llm, 'max_output_tokens', None)
            }
        }
    
    def _write_row_if_complete(self, row_name: str, new_paper_results: Dict[str, tuple[str, Dict[str, Any]]], 
                              papers_by_row: Dict[str, List[Path]], existing_rows: Dict[str, Dict[str, Any]], 
                              written_rows: Set[str], completed_rows: Set[str], output_path: Path, 
                              schema: Schema, docs_directory: Path):
        """Write a row to output file if all its papers are processed."""
        if row_name in written_rows or row_name in completed_rows:
            return
            
        # Check if all papers for this row have been processed
        expected_papers = {p.stem for p in papers_by_row.get(row_name, [])}
        processed_papers_for_row = {title for title, (r_name, _) in new_paper_results.items() if r_name == row_name}
        existing_papers = set(existing_rows.get(row_name, {}).get("_papers", []))
        all_papers_for_row = processed_papers_for_row | existing_papers
        
        if not expected_papers.issubset(all_papers_for_row):
            return  # Row not complete yet
            
        # Row is complete - assemble and write it
        if row_name in existing_rows:
            current_row = existing_rows[row_name].copy()
        else:
            current_row = {
                "_row_name": row_name,
                "_papers": [],
                "_metadata": self._create_metadata(schema, docs_directory),
                "document_directory": str(docs_directory)
            }
        
        # Merge new paper results for this row
        for paper_title, (paper_row_name, paper_data) in new_paper_results.items():
            if paper_row_name == row_name:
                existing_papers = current_row.get("_papers", [])
                if paper_title in existing_papers:
                    continue  # Skip duplicates

                if not existing_papers:
                    current_row.update(paper_data)
                    current_row["_papers"] = [paper_title]
                    current_row["_row_name"] = row_name
                else:
                    current_row = self.row_manager.merge_row_data(current_row, paper_data, paper_title)

        # Write row if it has actual data
        if any(key for key in current_row.keys() if not key.startswith('_')):
            try:
                with output_path.open('a', encoding="utf-8") as f_out:
                    f_out.write(json.dumps(current_row, ensure_ascii=False) + "\n")
                written_rows.add(row_name)
                print(f"✅ Completed and wrote row: {row_name}")
            except Exception as e:
                print(f"❌ Failed to write row {row_name}: {e}")
    
    def build_table_jsonl_multi_dirs(self,
                                    schema_path: Path,
                                    docs_directories: list[Path],
                                    output_path: Path,
                                    *,
                                    max_new_tokens: int = DEFAULT_MAX_NEW_TOKENS,
                                    resume: bool = False,
                                    mode: str = "all",
                                    retrieval_k: int = 8,
                                    max_workers: int = DEFAULT_MAX_WORKERS,
                                    known_units: Optional[Dict[str, List[str]]] = None,
                                    unit_targets_by_paper: Optional[Dict[str, Dict[str, Any]]] = None,
                                    feedback: Optional[str] = None) -> None:
        """
        Extract values from papers across multiple directories and write to JSONL.
        """
        # Aggregate all documents from all directories with their source info
        all_docs_with_source = []
        for docs_directory in docs_directories:
            docs = sorted(docs_directory.glob("*"))
            for doc in docs:
                if doc.is_file() and not self._is_system_file(doc.name):
                    all_docs_with_source.append((doc, docs_directory))
        
        if not all_docs_with_source:
            raise RuntimeError(f"No documents found across directories: {[str(d) for d in docs_directories]}")
        
        print(f"📁 Processing {len(all_docs_with_source)} documents from {len(docs_directories)} directories")
        
        # Use the existing build logic but with enhanced directory tracking
        self._build_table_multi_dirs_impl(
            schema_path, all_docs_with_source, output_path,
            max_new_tokens=max_new_tokens, resume=resume, mode=mode,
            retrieval_k=retrieval_k, max_workers=max_workers,
            known_units=known_units,
            unit_targets_by_paper=unit_targets_by_paper,
            feedback=feedback
        )

    def _build_table_multi_dirs_impl(self,
                                    schema_path: Path,
                                    docs_with_source: list[tuple[Path, Path]],  # (doc_path, source_dir)
                                    output_path: Path,
                                    *,
                                    max_new_tokens: int,
                                    resume: bool,
                                    mode: str,
                                    retrieval_k: int,
                                    max_workers: int,
                                    known_units: Optional[Dict[str, List[str]]] = None,
                                    unit_targets_by_paper: Optional[Dict[str, Dict[str, Any]]] = None,
                                    feedback: Optional[str] = None) -> None:
        """Implementation for multi-directory process
        ing."""
        schema = self._load_schema(schema_path)
        print(f"🗂️  Loaded schema with {len(schema.columns)} columns")
        
        # Group by row names
        papers_by_row = {}
        doc_to_source = {}  # Track source directory for each document
        
        for doc_path, source_dir in docs_with_source:
            doc_to_source[doc_path] = source_dir
            row_name = self.row_manager.extract_row_name_from_filename(doc_path.name)
            if row_name not in papers_by_row:
                papers_by_row[row_name] = []
            papers_by_row[row_name].append(doc_path)
        
        print(f"📊 Found {len(papers_by_row)} unique rows from documents")
        
        # Resume: documents an earlier, interrupted run finished are listed in a
        # progress file next to the output, and their rows are already in it.
        existing_rows, completed_rows = {}, set()
        done_names = self._prepare_progress(output_path, resume)
        processed_papers = {doc for doc, _ in docs_with_source if doc.name in done_names}
        if processed_papers:
            print(f"🔄 Resuming: {len(processed_papers)} document(s) already extracted, skipping them")
        
        # Process rows
        written_rows = set()
        total_rows = len(papers_by_row)

        if max_workers > 1 and schema.observation_unit:
            self._process_rows_with_units_parallel(
                list(papers_by_row.items()), doc_to_source, schema, retrieval_k,
                max_new_tokens, max_workers, processed_papers, written_rows,
                completed_rows, output_path,
                known_units=known_units,
                unit_targets_by_paper=unit_targets_by_paper,
                feedback=feedback,
            )
            papers_by_row_sequential = {}
        else:
            papers_by_row_sequential = papers_by_row

        for row_idx, (row_name, papers) in enumerate(papers_by_row_sequential.items(), 1):
            # Check for stop request before processing each row
            if self.should_stop and self.should_stop():
                print(f"\n🛑 Stop requested - exiting after {row_idx-1}/{total_rows} rows")
                self._stopped = True
                break

            print(f"\n🔄 Processing row {row_idx}/{total_rows}: {row_name}")

            if row_name in completed_rows:
                print(f"⏭️  Row {row_name} already completed, skipping...")
                written_rows.add(row_name)
                continue

            # Process with directory-specific GT_NES logic
            self._process_row_multi_dirs(
                row_name, papers, doc_to_source, schema, mode, retrieval_k,
                max_new_tokens, max_workers, existing_rows, processed_papers,
                written_rows, completed_rows, output_path,
                known_units=known_units,
                unit_targets_by_paper=unit_targets_by_paper,
                feedback=feedback
            )

        print(f"\n✅ Processing complete! Wrote {len(written_rows)} rows to {output_path}")

        # Print summary of skipped documents (no observation units found)
        self._report_skipped_documents_summary(output_path)
    
    def _process_row_multi_dirs(self,
                               row_name: str,
                               papers: list[Path],
                               doc_to_source: dict[Path, Path],
                               schema: Schema,
                               mode: str,
                               retrieval_k: int,
                               max_new_tokens: int,
                               max_workers: int,
                               existing_rows: dict,
                               processed_papers: set,
                               written_rows: set,
                               completed_rows: set,
                               output_path: Path,
                               known_units: Optional[Dict[str, List[str]]] = None,
                               unit_targets_by_paper: Optional[Dict[str, Dict[str, Any]]] = None,
                               feedback: Optional[str] = None) -> None:
        """Process a single row across multiple directories.

        Uses observation unit extraction - each document may produce multiple rows
        (one per observation unit instance).

        Raises:
            ValueError: If schema does not have observation_unit set.
        """
        observation_unit = schema.observation_unit

        if not observation_unit:
            raise ValueError("Schema must have observation_unit set for value extraction")

        # Observation unit extraction: each paper may produce multiple rows
        self._process_papers_with_observation_units(
            row_name, papers, doc_to_source, schema, retrieval_k,
            max_new_tokens, existing_rows, processed_papers,
            written_rows, output_path,
            known_units=known_units,
            unit_targets_by_paper=unit_targets_by_paper,
            feedback=feedback
        )

    def _process_papers_with_observation_units(
        self,
        row_name: str,
        papers: list[Path],
        doc_to_source: dict[Path, Path],
        schema: Schema,
        retrieval_k: int,
        max_new_tokens: int,
        existing_rows: dict,
        processed_papers: set,
        written_rows: set,
        output_path: Path,
        known_units: Optional[Dict[str, List[str]]] = None,
        unit_targets_by_paper: Optional[Dict[str, Dict[str, Any]]] = None,
        feedback: Optional[str] = None,
    ) -> None:
        """
        Process papers using observation unit extraction, potentially producing
        multiple rows per document.

        Args:
            row_name: Base row name (original document grouping)
            papers: List of paper paths to process
            doc_to_source: Mapping from paper path to source directory
            schema: Schema with observation_unit defined
            retrieval_k: Number of passages for retrieval
            max_new_tokens: Max tokens for LLM
            existing_rows: Previously extracted rows
            processed_papers: Set of already processed papers
            written_rows: Set of already written row names
            output_path: Output file path
        """
        observation_unit = schema.observation_unit
        total_units_written = 0

        for paper in papers:
            # Check for stop request before each paper
            if self.should_stop and self.should_stop():
                print("🛑 Stop requested during observation unit processing")
                self._stopped = True
                return

            if paper in processed_papers:
                continue

            if self._skip_out_of_scope_paper(paper, known_units, processed_papers, output_path):
                continue

            try:
                paper_text = self._start_paper(paper, schema, known_units)
                extraction_result = self._extract_paper_units(
                    paper, paper_text, doc_to_source, schema, retrieval_k,
                    max_new_tokens, known_units, unit_targets_by_paper, feedback,
                )

                # Check for stop after extraction (in case it took a while)
                if self.should_stop and self.should_stop():
                    self._stopped = True
                    return

                total_units_written += self._commit_paper_units(
                    row_name, paper, extraction_result, doc_to_source, schema,
                    output_path, processed_papers,
                )
            except Exception as e:
                self._record_failed_document(paper, e)

        # Mark original row_name as written if any units were written
        if total_units_written > 0:
            written_rows.add(row_name)
            print(f"✅ Completed {row_name}: {total_units_written} observation unit rows written")

    # The four helpers below split one document's work into the part that may
    # run on a worker thread (_extract_paper_units: LLM calls only) and the parts
    # that stay on the coordinating thread (reading the file, progress
    # callbacks, writing rows), so callbacks and output writes never run
    # concurrently.

    def _record_failed_document(self, paper: Path, error: BaseException) -> None:
        """One bad document must not end a long run, whatever the error (a bad
        API key included): report it as skipped and move on. It is not marked
        done, so a resumed run tries it again. Coordinating thread only."""
        traceback.print_exception(type(error), error, error.__traceback__)
        print(f"⚠️  Error processing {paper.name} for observation units, skipping it: {error}")
        self._skipped_documents.append(
            SkippedDocument(document=paper.stem, reason=f"Extraction failed: {error}")
        )

    def _skip_out_of_scope_paper(
        self, paper: Path, known_units, processed_papers: set, output_path: Path,
    ) -> bool:
        """Skip a document that scoped re-extraction marked with known_units=[]."""
        paper_title = paper.stem
        # Scoped re-extraction marks a document with known_units=[] when none
        # of its observation units are in scope for this run. Skip it here,
        # before touching the file or firing progress callbacks -- reading
        # the full text and reporting "processing" for a document we are
        # about to discard wastes I/O and misleads progress/log output.
        if known_units is not None and paper_title in known_units and not known_units[paper_title]:
            self._skipped_documents.append(
                SkippedDocument(document=paper_title, reason=NO_KNOWN_UNITS)
            )
            print(f"⏭️  Skipping {paper_title}: not in scope for this run")
            processed_papers.add(paper)
            self._mark_paper_done(output_path, paper, self._skipped_documents[-1])
            return True

        return False

    def _start_paper(self, paper: Path, schema: Schema, known_units) -> str:
        """Read a document and report it as started. Coordinating thread only."""
        paper_title = paper.stem
        paper_text = paper.read_text(encoding="utf-8", errors="ignore")
        paper_known_units = known_units.get(paper_title) if known_units else None
        if self.on_document_started:
            try:
                # Advance the progress counter by the number of observation
                # units this document actually contributes, not by 1 file --
                # a document can hold more than one known unit, and the
                # caller expresses total_documents in units once known_units
                # is in play (see reextraction_service._run_reextraction).
                unit_count_hint = len(paper_known_units) if paper_known_units else 1
                self.on_document_started(paper_title, unit_count_hint)
            except Exception:
                pass
        print(f"🔍 Processing {paper_title} for observation units ({schema.observation_unit.name})...")
        return paper_text

    def _extract_paper_units(
        self, paper: Path, paper_text: str, doc_to_source: dict, schema: Schema,
        retrieval_k: int, max_new_tokens: int, known_units, unit_targets_by_paper, feedback,
    ):
        """Run the LLM extraction for one document.

        Safe on a worker thread: it writes nothing and fires no TableBuilder
        callbacks. PaperProcessor keeps per-document state per thread. During a
        network or provider outage it waits for the outage to pass and redoes
        the document rather than failing it; only this document's thread waits.
        """
        paper_title = paper.stem
        source_dir = doc_to_source.get(paper, paper.parent)
        paper_known_units = known_units.get(paper_title) if known_units else None
        paper_unit_targets = unit_targets_by_paper.get(paper_title) if unit_targets_by_paper else None
        attempt = 0
        while True:
            try:
                return self.paper_processor.extract_values_for_paper_with_units(
                    paper_title=paper_title,
                    paper_text=paper_text,
                    schema=schema,
                    max_new_tokens=max_new_tokens,
                    mode="all",
                    retrieval_k=retrieval_k,
                    known_units=paper_known_units,
                    unit_targets=paper_unit_targets,
                    figures_dir=_paper_figures_dir(source_dir, paper),
                    feedback=feedback,
                )
            except Exception as e:
                if not recover_from_transient_error(e, attempt, self.should_stop):
                    raise
                attempt += 1

    def _commit_paper_units(
        self, row_name: str, paper: Path, extraction_result, doc_to_source: dict,
        schema: Schema, output_path: Path, processed_papers: set,
    ) -> int:
        """Write one document's unit rows and fire callbacks. Coordinating thread only.

        Returns the number of unit rows written.
        """
        observation_unit = schema.observation_unit
        paper_title = paper.stem
        source_dir = doc_to_source.get(paper, paper.parent)
        total_units_written = 0
        unit_rows = extraction_result.rows
        skip_reason = extraction_result.skip_reason

        if not unit_rows and skip_reason:
            self._skipped_documents.append(
                SkippedDocument(
                    document=paper_title,
                    reason=skip_reason.strip() or DEFAULT_SKIP_REASON,
                )
            )

        # Write each unit row
        for unit_row in unit_rows:
            # Add metadata
            unit_name = unit_row.get("_unit_name", paper_title)
            unit_row["_row_name"] = unit_name  # Use unit name as row name
            unit_row["_papers"] = [paper.name]
            unit_row["document_directory"] = str(source_dir)
            unit_row["_metadata"] = {
                "query": schema.query,
                "source_directories": [str(source_dir)],
                "observation_unit": observation_unit.name,
                "base_row_name": row_name,
            }

            # Write row if it has actual data columns
            if any(key for key in unit_row.keys() if not key.startswith('_') and key != "document_directory"):
                try:
                    with output_path.open('a', encoding="utf-8") as f_out:
                        f_out.write(json.dumps(unit_row, ensure_ascii=False) + "\n")
                    total_units_written += 1
                    print(f"  ✅ Wrote unit row: {unit_name}")

                    # Notify callbacks
                    if self.on_unit_row_written:
                        try:
                            self.on_unit_row_written(dict(unit_row))
                        except Exception as cb_err:
                            print(f"  ⚠️ on_unit_row_written callback error: {cb_err}")
                    if self.on_value_extracted:
                        for col_name, col_value in unit_row.items():
                            if not col_name.startswith('_') and col_name != "document_directory":
                                self.on_value_extracted(unit_name, col_name, col_value)

                except Exception as e:
                    print(f"  ❌ Failed to write unit row {unit_name}: {e}")

        processed_papers.add(paper)
        self._mark_paper_done(
            output_path, paper,
            self._skipped_documents[-1] if (not unit_rows and skip_reason) else None,
        )
        return total_units_written

    def _process_rows_with_units_parallel(
        self,
        rows: list,
        doc_to_source: dict,
        schema: Schema,
        retrieval_k: int,
        max_new_tokens: int,
        max_workers: int,
        processed_papers: set,
        written_rows: set,
        completed_rows: set,
        output_path: Path,
        known_units: Optional[Dict[str, List[str]]] = None,
        unit_targets_by_paper: Optional[Dict[str, Dict[str, Any]]] = None,
        feedback: Optional[str] = None,
    ) -> None:
        """Process documents of several rows in parallel, writing in the original order.

        Up to ``max_workers`` documents are extracted at once. Reading files,
        progress callbacks and writing rows stay on this thread, and results are
        committed strictly in document order, so the output and the callback
        sequence match the sequential path.
        """
        jobs = []  # (row_name, paper), in the original order
        for row_name, papers in rows:
            if row_name in completed_rows:
                print(f"⏭️  Row {row_name} already completed, skipping...")
                written_rows.add(row_name)
                continue
            for paper in papers:
                jobs.append((row_name, paper))

        papers_left = {}
        for row_name, _ in jobs:
            papers_left[row_name] = papers_left.get(row_name, 0) + 1
        units_by_row = {}

        print(f"🚀 Processing {len(jobs)} documents with {max_workers} parallel workers")
        results = {}   # job index -> ("ok", result) | ("error", exc) | ("done", None)
        inflight = {}  # future -> job index
        next_submit = 0
        next_commit = 0
        executor = ThreadPoolExecutor(max_workers=max_workers)
        try:
            while next_commit < len(jobs):
                stop = bool(self.should_stop and self.should_stop())
                if stop:
                    print("🛑 Stop requested during observation unit processing")
                    self._stopped = True
                    return

                # Keep up to max_workers documents in flight.
                while len(inflight) < max_workers and next_submit < len(jobs):
                    idx = next_submit
                    next_submit += 1
                    _, paper = jobs[idx]
                    if paper in processed_papers or self._skip_out_of_scope_paper(
                        paper, known_units, processed_papers, output_path
                    ):
                        results[idx] = ("done", None)
                        continue
                    try:
                        paper_text = self._start_paper(paper, schema, known_units)
                    except Exception as e:
                        results[idx] = ("error", e)
                        continue
                    # Run in a copy of this thread's context, so context
                    # variables (the backend's session id in log lines) reach
                    # the worker. A plain submit starts from an empty context.
                    future = executor.submit(
                        contextvars.copy_context().run,
                        self._extract_paper_units, paper, paper_text, doc_to_source,
                        schema, retrieval_k, max_new_tokens, known_units,
                        unit_targets_by_paper, feedback,
                    )
                    inflight[future] = idx

                # Commit every finished document that is next in order.
                while next_commit in results:
                    kind, value = results.pop(next_commit)
                    row_name, paper = jobs[next_commit]
                    if kind == "ok":
                        try:
                            units_by_row[row_name] = units_by_row.get(row_name, 0) + self._commit_paper_units(
                                row_name, paper, value, doc_to_source, schema,
                                output_path, processed_papers,
                            )
                        except Exception as e:
                            self._record_failed_document(paper, e)
                    elif kind == "error":
                        self._record_failed_document(paper, value)
                    papers_left[row_name] -= 1
                    if papers_left[row_name] == 0 and units_by_row.get(row_name, 0) > 0:
                        written_rows.add(row_name)
                        print(f"✅ Completed {row_name}: {units_by_row[row_name]} observation unit rows written")
                    next_commit += 1

                if next_commit >= len(jobs) or not inflight:
                    continue

                done, _ = wait(list(inflight), return_when=FIRST_COMPLETED)
                for future in done:
                    idx = inflight.pop(future)
                    try:
                        results[idx] = ("ok", future.result())
                    except Exception as e:
                        results[idx] = ("error", e)
        finally:
            # On stop or error, drop documents that have not started; let the
            # running ones finish their current call.
            executor.shutdown(wait=True, cancel_futures=True)

    def _process_row_one_by_one_multi_dirs(self, current_row: dict, papers: list[Path],
                                          doc_to_source: dict, schema: Schema,
                                          retrieval_k: int, max_new_tokens: int,
                                          existing_rows: dict, processed_papers: set) -> None:
        """Process row one column at a time (multi-directory version).

        For each column, try each paper until we find a value.
        Papers are NOT marked as 'processed' here - that tracking is for resume logic,
        not for skipping papers within a single row's extraction.
        """
        row_name = current_row.get("_row_name")

        for column in schema.columns:
            # Check for stop request
            if self.should_stop and self.should_stop():
                print("🛑 Stop requested during column processing")
                self._stopped = True
                return

            # Handle both dict and Column object formats
            if isinstance(column, dict):
                column_name = column.get('column') or column.get('name')
            else:
                column_name = column.name

            if column_name in current_row:
                continue

            for paper in papers:
                # Check for stop request
                if self.should_stop and self.should_stop():
                    print("🛑 Stop requested during paper processing")
                    self._stopped = True
                    return
                # Note: Don't skip based on processed_papers here - we need to try
                # each paper for EACH column, not skip after first column extraction

                try:
                    paper_text = paper.read_text(encoding="utf-8", errors="ignore")
                    # Create a single-column schema for this extraction
                    single_column_schema = Schema(
                        query=schema.query,
                        columns=[column],
                        max_keys=1
                    )
                    result = self.paper_processor.extract_values_for_paper(
                        paper.stem, paper_text, single_column_schema,
                        max_new_tokens, mode="one_by_one", retrieval_k=retrieval_k,
                        row_name=row_name
                    )
                    # Check stop after extraction returns
                    if self.should_stop and self.should_stop():
                        self._stopped = True
                        return
                    if result and column_name in result:
                        current_row.update(result)
                        break  # Found value for this column, move to next column
                except Exception as e:
                    print(f"⚠️  Error processing {paper.name} for column {column_name}: {e}")

        # Mark all papers as processed AFTER extracting all columns for this row
        for paper in papers:
            processed_papers.add(paper)
    
    def _process_row_all_multi_dirs(self, current_row: dict, papers: list[Path],
                                   doc_to_source: dict, schema: Schema,
                                   retrieval_k: int, max_new_tokens: int,
                                   max_workers: int, existing_rows: dict,
                                   processed_papers: set) -> None:
        """Process row with all columns at once (multi-directory version)."""
        unprocessed_papers = [p for p in papers if p not in processed_papers]
        row_name = current_row.get("_row_name")

        if max_workers > 1 and len(unprocessed_papers) > 1:
            # Parallel processing
            import concurrent.futures
            with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
                future_to_paper = {
                    executor.submit(
                        contextvars.copy_context().run,
                        self._extract_values_from_paper_file,
                        paper, schema, retrieval_k, max_new_tokens, row_name
                    ): paper for paper in unprocessed_papers
                }

                for future in concurrent.futures.as_completed(future_to_paper):
                    # Check for stop request
                    if self.should_stop and self.should_stop():
                        print("🛑 Stop requested - cancelling pending futures")
                        self._stopped = True
                        # Cancel any pending futures
                        for pending_future in future_to_paper:
                            pending_future.cancel()
                        return

                    paper = future_to_paper[future]
                    try:
                        result = future.result()
                        if result:
                            # Merge result into current row
                            for key, value in result.items():
                                if key not in current_row:
                                    current_row[key] = value
                            processed_papers.add(paper)
                    except Exception as e:
                        print(f"⚠️  Error processing {paper.name}: {e}")
        else:
            # Sequential processing
            for paper in unprocessed_papers:
                # Check for stop request
                if self.should_stop and self.should_stop():
                    print("🛑 Stop requested during sequential processing")
                    self._stopped = True
                    return

                try:
                    result = self._extract_values_from_paper_file(
                        paper, schema, retrieval_k, max_new_tokens, row_name
                    )
                    # Check stop after extraction returns
                    if self.should_stop and self.should_stop():
                        self._stopped = True
                        return
                    if result:
                        # Merge result into current row
                        for key, value in result.items():
                            if key not in current_row:
                                current_row[key] = value
                        processed_papers.add(paper)
                except Exception as e:
                    print(f"⚠️  Error processing {paper.name}: {e}")
    
    def _extract_values_from_paper_file(self, paper_path: Path, schema: Schema,
                                       retrieval_k: int, max_new_tokens: int,
                                       row_name: str = None) -> dict:
        """Helper method to extract values from a paper file."""
        try:
            paper_text = paper_path.read_text(encoding="utf-8", errors="ignore")
            paper_title = paper_path.stem
            # Derive row_name if not provided
            if row_name is None:
                row_name = self.row_manager.extract_row_name_from_filename(paper_path.name)
            return self.paper_processor.extract_values_for_paper(
                paper_title, paper_text, schema, max_new_tokens,
                mode="all", retrieval_k=retrieval_k,
                row_name=row_name
            )
        except Exception as e:
            print(f"⚠️  Error reading or processing {paper_path.name}: {e}")
            return {}
    
    def build_table_jsonl(self,
                         schema_path: Path,
                         docs_directory: Path,
                         output_path: Path,
                         *,
                         max_new_tokens: int = DEFAULT_MAX_NEW_TOKENS,
                         resume: bool = False,
                         mode: str = "all",
                         retrieval_k: int = 8,
                         max_workers: int = DEFAULT_MAX_WORKERS) -> None:
        """
        Extract values from papers and write to JSONL, grouping by row names and merging intelligently.
        Each row represents a unique row name with data from potentially multiple papers.
        """
        # Load schema
        schema = self._load_schema(schema_path)

        docs = sorted(docs_directory.glob("*"))
        # Filter out system/hidden files
        docs = [d for d in docs if d.is_file() and not self._is_system_file(d.name)]
        if not docs:
            raise RuntimeError(f"No docs found under {docs_directory.resolve()}")

        # Group papers by row name
        print("📋 Grouping papers by row name...")
        papers_by_row = self.row_manager.group_papers_by_row(docs)
        
        print(f"📊 Found {len(papers_by_row)} unique row names from {len(docs)} papers")
        for row_name, papers in papers_by_row.items():
            print(f"  • {row_name}: {len(papers)} papers")

        # Resume logic - load existing rows and track completion
        existing_rows, processed_papers, completed_rows = (
            self._load_existing_data(output_path, papers_by_row) if resume else ({}, set(), set())
        )

        # Determine what work needs to be done
        papers_to_process = []
        for row_name, papers_for_row in papers_by_row.items():
            # Skip rows that are already complete
            if row_name in completed_rows:
                continue
                
            for doc_path in papers_for_row:
                paper_title = doc_path.stem
                if paper_title not in processed_papers:
                    papers_to_process.append(doc_path)
        
        if not papers_to_process:
            print("✅ All papers already processed. Nothing to do.")
            return
        
        # Track which rows have been written to avoid duplicates
        written_rows = set()
        
        # Initialize output file
        if not resume or not output_path.exists():
            # Start fresh
            with output_path.open('w', encoding="utf-8") as f:
                pass  # Create empty file
        else:
            # Create backup and start fresh for incremental writing
            backup_path = output_path.with_suffix(f".backup.{int(time.time())}")
            try:
                shutil.copy2(output_path, backup_path)
                print(f"🔒 Created backup: {backup_path}")
            except Exception as e:
                print(f"⚠️  Could not create backup: {e}")
            
            # Write existing complete rows first - preserve them exactly as they were
            with output_path.open('w', encoding="utf-8") as f_out:
                for row_name, row_data in existing_rows.items():
                    if row_name in completed_rows:
                        # Write existing completed rows exactly as they were (no modifications)
                        f_out.write(json.dumps(row_data, ensure_ascii=False) + "\n")
                        written_rows.add(row_name)

        # Process papers with incremental row writing
        paper_results = {}
        papers_processed = 0

        if max_workers == 0:
            # Sequential processing
            print(f"🔄 Processing {len(papers_to_process)} papers sequentially with incremental writing...")
            for doc_path in tqdm(papers_to_process, desc="processing papers"):
                # Check for stop request
                if self.should_stop and self.should_stop():
                    print(f"\n🛑 Stop requested - exiting after {papers_processed} papers")
                    self._stopped = True
                    break

                try:
                    row_name, paper_title, extracted_data = self.paper_processor.process_single_paper(
                        doc_path, schema, max_new_tokens, mode, retrieval_k, processed_papers
                    )
                    if extracted_data is not None:
                        paper_results[paper_title] = (row_name, extracted_data)
                        papers_processed += 1

                        # Try to write row if complete
                        self._write_row_if_complete(row_name, paper_results, papers_by_row, existing_rows,
                                                  written_rows, completed_rows, output_path, schema, docs_directory)

                except Exception as e:
                    print(f"⚠️  Error processing {doc_path.stem}: {e}")
        else:
            # Parallel processing with incremental writing
            print(f"🚀 Processing {len(papers_to_process)} papers using {max_workers} parallel workers with incremental writing...")
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                future_to_paper = {
                    executor.submit(
                        contextvars.copy_context().run,
                        self.paper_processor.process_single_paper,
                        doc_path, schema, max_new_tokens, mode, retrieval_k, processed_papers
                    ): doc_path
                    for doc_path in papers_to_process
                }

                for future in tqdm(as_completed(future_to_paper), total=len(papers_to_process), desc="processing papers"):
                    # Check for stop request
                    if self.should_stop and self.should_stop():
                        print(f"\n🛑 Stop requested - cancelling pending futures after {papers_processed} papers")
                        self._stopped = True
                        # Cancel any pending futures
                        for pending_future in future_to_paper:
                            pending_future.cancel()
                        break

                    doc_path = future_to_paper[future]
                    try:
                        row_name, paper_title, extracted_data = future.result()
                        if extracted_data is not None:
                            paper_results[paper_title] = (row_name, extracted_data)
                            papers_processed += 1

                            # Try to write row if complete
                            self._write_row_if_complete(row_name, paper_results, papers_by_row, existing_rows,
                                                      written_rows, completed_rows, output_path, schema, docs_directory)

                    except Exception as e:
                        print(f"⚠️  Error in parallel processing for {doc_path.stem}: {e}")

        # Final check: write any remaining incomplete rows
        print("📝 Writing any remaining incomplete rows...")
        remaining_rows = 0
        for row_name in papers_by_row.keys():
            if row_name not in written_rows and row_name not in completed_rows:
                self._write_row_if_complete(row_name, paper_results, papers_by_row, existing_rows,
                                          written_rows, completed_rows, output_path, schema, docs_directory)
                if row_name in written_rows:
                    remaining_rows += 1

        total_rows = len(written_rows) + len(completed_rows)
        print(f"✅ Incremental processing complete: {papers_processed} papers processed into {total_rows} total rows ➜ {output_path.resolve()}")
        if remaining_rows > 0:
            print(f"📄 Wrote {remaining_rows} additional incomplete rows at the end")