import { formatBytes } from '@/lib/format'
import type { TransferJob, TransferKind, TransferMount, TransferProgress, TransferState } from '@/lib/transfer-types'

/** Job states that no longer change without a new run. */
export const TERMINAL_STATES: TransferState[] = ['completed', 'failed', 'canceled', 'partial_success']

export const TRANSFER_STATES: TransferState[] = [
  'pending',
  'planning',
  'dispatching',
  'running',
  'canceling',
  'completed',
  'failed',
  'canceled',
  'partial_success',
]

export type TransferTone = 'active' | 'success' | 'warning' | 'danger' | 'muted'

export function isTerminalState(state: string): boolean {
  return (TERMINAL_STATES as string[]).includes(state)
}

export function canCancel(state: string): boolean {
  return !isTerminalState(state) && state !== 'canceling'
}

export function canRetry(state: string): boolean {
  return isTerminalState(state)
}

export function transferStateTone(state: string): TransferTone {
  if (state === 'completed') return 'success'
  if (state === 'partial_success') return 'warning'
  if (state === 'failed') return 'danger'
  if (state === 'canceled' || state === 'canceling' || state === 'stale') return 'muted'
  return 'active'
}

export function displayState(state: string): string {
  return (state || 'unknown').replace(/_/g, ' ')
}

/** A completed job has no bytes left, even when an incremental plan planned no
 * tasks at all: the bar is full, not empty. */
export function progressPercent(
  progress: TransferProgress | null | undefined,
  state?: string,
): number {
  if (state === 'completed') {
    return 100
  }
  if (!progress) {
    return 0
  }
  const total = Number(progress.total_size) || 0
  const loaded = Number(progress.loaded_size) || 0
  if (total <= 0) {
    return 0
  }
  return Math.min(100, Math.max(0, Math.floor((loaded * 100) / total)))
}

/** Why a plan had no tasks: load skips what is already cached; resync skips
 * unchanged entries and entries it must leave alone (unflushed or actively
 * written), so its count is not an "already in sync" count. `null` when
 * nothing was skipped. */
export function skippedProgressLabel(job: TransferJob): string | null {
  const files = Number(job.progress.skipped_files) || 0
  if (files <= 0) {
    return null
  }
  if (job.kind === 'resync') {
    return `${files.toLocaleString()} entries skipped`
  }
  return `${files.toLocaleString()} files already cached (${formatBytes(job.progress.skipped_size)})`
}

export function shortId(jobId: string | null | undefined): string {
  return jobId ? jobId.slice(0, 8) : '-'
}

/** Job duration in ms: final duration once terminal, elapsed since creation otherwise. */
export function jobDurationMs(job: TransferJob): number {
  const end = isTerminalState(job.state) ? job.updated_at : Date.now()
  return Math.max(0, end - job.created_at)
}

/** Mirror `curvine_fs_api::Path::normalize_path`: collapse duplicate slashes
 * and strip trailing ones (the root "/" is kept). */
function normalizePath(path: string): string {
  const collapsed = path.replace(/\/+/g, '/')
  return collapsed.length > 1 ? collapsed.replace(/\/+$/, '') : collapsed
}

/** Mirror the server's source normalization (`Path::from_str` +
 * `target_path_for_source`): cv:// and scheme-less sources reduce to their
 * pathname; other schemes keep `scheme://authority` + the normalized path. */
function normalizeSource(source: string): string {
  const schemeEnd = source.indexOf('://')
  if (schemeEnd < 0) {
    return normalizePath(source)
  }
  const scheme = source.slice(0, schemeEnd)
  const after = source.slice(schemeEnd + 3)
  const slash = after.indexOf('/')
  const path = normalizePath(slash >= 0 ? after.slice(slash) : '/')
  if (scheme === 'cv') {
    return path
  }
  const authority = slash >= 0 ? after.slice(0, slash) : after
  return `${scheme}://${authority}${path}`
}

/** Path components as `Path::get_components` sees them (root "/" has none). */
function pathComponents(path: string): string[] {
  const normalized = normalizePath(path)
  return normalized === '/' ? [] : normalized.split('/')
}

/**
 * Client-side preview of the server's `target_path_from_mount`: load maps a
 * UFS source onto its Curvine mount path, export maps a Curvine source back
 * to UFS. The source is normalized exactly like the server (cv:// pathname,
 * collapsed slashes) and matched by path components; the transfer service
 * still derives the target authoritatively.
 */
export function deriveTransferTarget(
  kind: TransferKind,
  source: string,
  mounts: TransferMount[],
): string | null {
  const src = normalizeSource(source.trim())
  if (!src) {
    return null
  }
  const srcComponents = pathComponents(src)
  for (const mount of mounts) {
    const from = kind === 'load' ? mount.ufs_path : mount.cv_path
    const to = (kind === 'load' ? mount.cv_path : mount.ufs_path).replace(/\/+$/, '')
    const fromComponents = pathComponents(from)
    const matches =
      fromComponents.length <= srcComponents.length &&
      fromComponents.every((component, index) => component === srcComponents[index])
    if (!matches) {
      continue
    }
    const suffix = srcComponents
      .slice(fromComponents.length)
      .join('/')
      .replace(/^\/+/, '')
    return suffix ? `${to}/${suffix}` : to || '/'
  }
  return null
}
