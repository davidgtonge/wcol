/**
 * The functions the hosts call in each Wasm module, checked when one is instantiated and, before
 * that, when it is built: `scripts/build-split-wasm.mjs` runs on Node alone, which reads this
 * file as its types are the only TypeScript in it.
 */

import type { PlannerExports, PoolWasm } from "./wasm-stream.ts";

/** What every module exports for its hosts. */
export const POOL_EXPORTS = [
  "wcs_alloc", "wcs_dealloc", "wcs_last_error_ptr", "wcs_last_error_len", "wcs_last_error_class",
  "wcs_sp_open_graph", "wcs_sp_close", "wcs_sp_step",
  "wcs_sp_in_ptr", "wcs_sp_in_free", "wcs_sp_in_commit", "wcs_sp_in_end", "wcs_sp_in_absent",
  "wcs_sp_out_len", "wcs_sp_out_ptr", "wcs_sp_out_release", "wcs_sp_out_done", "wcs_sp_out_changed",
  "wcs_sp_read_at_ticket", "wcs_sp_read_at_source", "wcs_sp_read_at_offset", "wcs_sp_read_at_len",
  "wcs_sp_complete_read_at", "wcs_sp_read_room", "wcs_sp_read_landed", "wcs_sp_take_read_at",
  "wcs_sp_error_ptr", "wcs_sp_error_len", "wcs_sp_error_class",
  "wcs_sp_spill_op", "wcs_sp_spill_append_len", "wcs_sp_spill_append_ptr",
  "wcs_sp_spill_run_upload_len", "wcs_sp_spill_run_upload_ptr", "wcs_sp_spill_read_slot", "wcs_sp_spill_complete",
  "wcs_sp_is_resident", "wcs_sp_command", "wcs_sp_response_ptr", "wcs_sp_response_len",
] as const satisfies readonly (keyof PoolWasm)[];

/** The coordinator module's exports besides the pool's: the planner, JSON and K-means. */
export const COORDINATOR_EXPORTS = [
  "wcol_plan_output_ptr", "wcol_job_sources", "wcol_iceberg_table", "wcol_iceberg_append", "wcol_plan_job",
  "wcol_concat_program", "wcol_result_json", "wcol_result_output_ptr",
  "wcol_iterative_kmeans_merge_moments", "wcol_iterative_kmeans_prepare",
  "wcol_iterative_kmeans_merge", "wcol_iterative_kmeans_update", "wcol_iterative_kmeans_centroids_json",
  "wcol_iterative_kmeans_output_ptr",
] as const satisfies readonly (keyof PlannerExports)[];
