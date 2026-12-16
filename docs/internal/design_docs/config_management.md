# DVT Validation Configuration Management Design

This document provides a comprehensive overview of how the Data Validation Tool (DVT) utilizes, stores, and executes configuration files and directories. It serves as the single source of truth for DVT's validation configuration architecture.

---

## 1. Overview of Configuration Options

DVT supports storing validation definitions in configurations rather than executing them immediately. This enables:
*   **Reproducibility**: Re-running the same validations easily.
*   **Orchestration**: Splitting large validations and running them concurrently in distributed environments (e.g., Kubernetes, Cloud Run).
*   **Application Integration**: Exposing validation definitions as JSON for consumption by external applications.

DVT provides two primary storage strategies: **Single File** (YAML/JSON) and **Directory-Based** (YAML/JSON).

### CLI Options Matrix

| CLI Command | Storage Option | Format | Output Structure | Target Requirement | Empty Dir Enforcement |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`validate`** (standard) | `--config-file` / `-c` | YAML | Single File | Optional (runs validation if omitted) | N/A |
| | `--config-file-json` / `-cj` | JSON | Single File | Optional (runs validation if omitted) | N/A |
| | `--config-dir` / `-cdir` | YAML | Flat Directory | Optional (runs validation if omitted) | **Yes** (Aborts if not empty) |
| | `--config-dir-json` / `-cdirj` | JSON | Flat Directory | Optional (runs validation if omitted) | **Yes** (Aborts if not empty) |
| **`generate-table-partitions`** | `--config-dir` / `-cdir` | YAML | Nested Directory | **Required** | **No** (Overwrites/Merges) |
| **`configs run`** | `--config-file` / `-c` | YAML | N/A (Input File) | **Required** (if no `--config-dir`) | N/A |
| | `--config-dir` / `-cdir` | YAML | N/A (Input Dir) | **Required** (if no `--config-file`) | N/A |

*Note: Custom-query validations (`validate custom-query`) do not support directory-based storage. It is assumed that custom-query validations with have unique inputs that require a single output file.*

---

## 2. Storage Strategies & Directory Structures

### A. Single-File Configuration (Default)
When using `--config-file` or `--config-file-json`, DVT consolidates all validation tasks specified in the command (even across multiple tables) into a **single** file.

*   **YAML (`--config-file`)**: Standard format for manual editing and re-runs.
*   **JSON (`--config-file-json`)**: Intended for programmatic integration.

### B. Flat Directory-Based Configuration (Standard Validations)
When running standard validations (`validate column/row/schema`) with `--config-dir` or `--config-dir-json`, DVT generates **one configuration file per table validation task**.

*   **Directory Structure**: Flat. All files are written directly to the specified directory.
*   **Naming Convention**: `[schema].[table].[extension]`
    *   If schema is omitted: `[table].[extension]`
    *   Example: `dbo.customers.yaml` or `sales.json`
*   **Collision Prevention**: If the same table appears multiple times in the same execution list, DVT appends an incremental suffix (e.g., `dbo.customers_1.yaml`, `dbo.customers_2.yaml`).
*   **Overwrite Protection**: DVT strictly enforces that the target directory must be empty or not exist. If files are present, DVT aborts execution with a `ValueError` to prevent accidental data loss.

### C. Nested Directory-Based Configuration (Partitioned Validations)
The `generate-table-partitions` command splits a single large table validation (specifically `row` validations) into multiple chunked validations based on primary keys. It **requires** directory-based storage.

*   **Directory Structure**: Nested. DVT automatically creates a subdirectory for each table.
    *   Structure: `<config_dir>/<schema>.<table_name>/`
    *   Example: `my_partitions/dbo.customers/`
*   **Naming Convention**: Files inside the subdirectory are sequentially numbered: `0000.yaml`, `0001.yaml`, `0002.yaml` up to `9999.yaml`.
*   **Parts Per File**: The `--parts-per-file` (or `-ppf`) option (default: 1) controls how many partition validation blocks are packed into a single YAML file.
*   **Overwrite Protection**: Unlike standard validations, `generate-table-partitions` **does not** enforce an empty directory. It will write or overwrite files in the target directory directly.
*   **File Limit**: DVT limits the number of generated files to 10,000 per run. If the generated partition count divided by `--parts-per-file` exceeds 10,000, the command errors. `--partition-num` is checked before connecting to the tables; `--rows-per-partition` is checked after the source row count is retrieved.

---

## 3. Execution and Orchestration Flow

### A. Standard Directory Execution
To run all validations stored in a directory, use:
```bash
data-validation configs run --config-dir <path_to_directory>
```
*   **Non-Recursive Behavior**: `configs run` lists and executes `.yaml` files **only** in the immediate directory (sorted alphabetically by filename). It does not traverse subdirectories.
*   **Empty Directory Validation**: If no `.yaml` files exist in the target directory (for example, due to a misspelled Cloud Storage prefix), DVT raises a `ValueError` rather than silently reporting a successful no-op run.
*   **Continue-on-Error Execution**: Files are executed sequentially by default. If a validation file raises an exception, the error (with stack trace) is logged and execution continues through the remaining files; a `ValidationException` is raised once all files have been attempted.
*   **Executing Partitioned Validations**: Because `generate-table-partitions` nests files under `<config_dir>/<schema>.<table_name>/`, you **must target the specific table subdirectory** to run them:
    ```bash
    data-validation configs run --config-dir my_partitions/dbo.customers/
    ```
*   **YAML Exclusivity**: CLI execution via `configs run` only supports YAML files. Any `.json` files in the directory are ignored (as `list_validations` filters strictly for `.yaml` extensions).

#### Config Directory Concurrency

Use `data-validation configs run --config-dir configs --concurrency 4` to run
up to four YAML files concurrently. The allowed range is 1 to 128; the default
of 1 preserves sorted serial execution. Validations within a file remain serial.
Each file builds its own source and target clients, and DVT attempts cleanup
when the file finishes. The existing cleanup helper disposes Oracle and
PostgreSQL clients; it does not support all backends.

All files are attempted even if loading or executing one fails, and a combined
validation exception is raised afterwards. A failure can stop remaining
validations in its file, as with serial runs, unless `--continue-on-error` is
set, in which case the failure is logged and the remaining validations in the
file still run. Reported validation failures are not execution exceptions.

Complete report and dry-run output blocks are serialized, but file completion
order is not guaranteed. Run-ID/config-file logging helps identify validations
when logs interleave. Concurrent CSV/JSON output remains per validation, not a
single combined document.

Choose the worker count according to database connection and workload limits,
and available local memory and CPU. Source and target queries can also run
concurrently within each validation. The flag bounds active files, not database
connections or queries. Values greater than 1 require `--config-dir` and cannot
be combined with `--kube-completions`; indexed execution retains its existing
single-file selection behavior.

### B. Distributed Orchestration (`--kube-completions`)
For large-scale migrations, validations stored in a directory (either flat table-per-file directories or partitioned subdirectories) can be executed concurrently in containerized environments like Kubernetes (Indexed Jobs) or Cloud Run (Jobs).

When executing with `--kube-completions` (or `-kc`):
```bash
data-validation configs run --config-dir <path_to_directory> --kube-completions
```
1.  DVT detects the orchestrator-supplied task index environment variable:
    *   `JOB_COMPLETION_INDEX` (Kubernetes)
    *   `CLOUD_RUN_TASK_INDEX` (Cloud Run)
2.  All `.yaml` files in `--config-dir` are sorted alphabetically by filename (`all_files`).
3.  DVT checks the total task count from `JOB_COMPLETION_COUNT` (Kubernetes) or `CLOUD_RUN_TASK_COUNT` (Cloud Run):
    *   If `JOB_COMPLETION_COUNT` (and `CLOUD_RUN_TASK_COUNT`) is not set, DVT logs a warning stating it should be set to the number of validation files in the directory.
    *   If `CLOUD_RUN_TASK_COUNT` or `JOB_COMPLETION_COUNT` is less than the number of validation files in the directory, DVT logs a warning that the validation is likely to be partial.
4.  If `job_index < len(all_files)`, DVT selects `all_files[job_index]` and executes **only** that single file. This works with any directory of YAML files regardless of naming convention (both `dbo.customers.yaml` and `0000.yaml`).
5.  If `job_index >= len(all_files)`, DVT raises a `ValueError` indicating that no validation file exists for the index because too many jobs/tasks were instantiated.

---

## 4. Technical Debt & Future Alignments

To maintain backward compatibility, several inconsistencies currently exist in DVT's configuration handling. These should be targeted for alignment in future updates:

1.  **Empty Directory Enforcement**:
    *   *Current*: Standard validations abort if the directory is not empty; partition generation silently overwrites/merges.
    *   *Goal*: Implement safe overwrite protection (or explicit `--force` flags) consistently across all directory-writing commands.
2.  **JSON Execution Support**:
    *   *Current*: DVT can write JSON directories, but cannot execute them via `configs run`.
    *   *Goal*: Allow `configs run` to optionally parse and execute JSON-based configuration directories.
