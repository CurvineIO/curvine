import { useCallback, useEffect, useState, type FormEvent, type ReactNode } from 'react'
import { ArrowLeft, RefreshCw } from 'lucide-react'
import { Link, useLocation, useNavigate, useParams, useSearchParams } from 'react-router-dom'
import { Badge } from '@/components/ui/badge'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { TransferStateBadge } from '@/components/transfer-state-badge'
import { api } from '@/lib/api'
import { useAutoRefreshEffect } from '@/lib/auto-refresh'
import { formatBytes, formatTimestamp } from '@/lib/format'
import { canCancel, canRetry, isTerminalState, progressPercent, skippedProgressLabel } from '@/lib/transfer'
import type {
  TransferJob,
  TransferTask,
  TransferTaskSummary,
  TransferWorkerAddress,
} from '@/lib/transfer-types'
import { cn } from '@/lib/utils'

const TASK_PAGE_SIZE = 50
const TASK_INDEX_MARKER = '_task_'
const TASK_FILTER_STATES = ['pending', 'running', 'completed', 'failed', 'canceled', 'stale'] as const

interface TaskFilters {
  path: string
  state: string
  worker: string
}

const EMPTY_TASK_FILTERS: TaskFilters = { path: '', state: '', worker: '' }

const filterInputClassName =
  'h-9 w-full rounded-md border bg-secondary/40 px-3 text-sm outline-none placeholder:text-muted-foreground/70 focus:border-sky-500/60 focus:ring-2 focus:ring-sky-500/20'

function normalizeTaskState(value: string | null): string {
  return value && (TASK_FILTER_STATES as readonly string[]).includes(value) ? value : ''
}

function taskFiltersFromParams(params: URLSearchParams): TaskFilters {
  return {
    path: params.get('path') ?? '',
    state: normalizeTaskState(params.get('state')),
    worker: params.get('worker') ?? '',
  }
}

function taskFiltersToParams(filters: TaskFilters): URLSearchParams {
  const params = new URLSearchParams()
  if (filters.path) {
    params.set('path', filters.path)
  }
  if (filters.state) {
    params.set('state', filters.state)
  }
  if (filters.worker) {
    params.set('worker', filters.worker)
  }
  return params
}

function workerOptionLabel(address: TransferWorkerAddress): string {
  const host = address.ip_addr || address.hostname
  const endpoint = host ? `${host}:${address.rpc_port}` : `worker ${address.worker_id}`
  return address.hostname && address.hostname !== address.ip_addr
    ? `${endpoint} (${address.hostname})`
    : endpoint
}

/**
 * The filter value is the endpoint the dropdown shows, so it reads the same in
 * the URL. A worker that is no longer live has no address and falls back to its
 * id, which the backend still matches exactly.
 */
function workerOptionValue(address: TransferWorkerAddress): string {
  return address.ip_addr ? `${address.ip_addr}:${address.rpc_port}` : String(address.worker_id)
}

/** `{job_id}_task_{n}` renders as `#n`; the full id is in the cell tooltip. */
function taskLabel(taskId: string): string {
  const marker = taskId.lastIndexOf(TASK_INDEX_MARKER)
  if (marker >= 0) {
    return `#${taskId.slice(marker + TASK_INDEX_MARKER.length)}`
  }
  return taskId.slice(0, 12) || '-'
}

/** Path of the task's file relative to the job root. */
function taskFile(task: TransferTask, job: TransferJob): string {
  const relativeTo = (base: string, path: string) => {
    const prefix = base.endsWith('/') ? base : `${base}/`
    return path.startsWith(prefix) ? path.slice(prefix.length) : ''
  }
  return (
    relativeTo(job.target_path, task.target_path) ||
    relativeTo(job.source_path, task.source_path) ||
    task.target_path ||
    task.source_path ||
    '-'
  )
}

function workerEndpoint(task: TransferTask): string {
  const address = task.worker_address
  const host = address ? address.ip_addr || address.hostname : ''
  return host ? `${host}:${address?.rpc_port}` : ''
}

function workerHost(task: TransferTask): string {
  const address = task.worker_address
  if (!address) {
    return ''
  }
  return address.hostname && address.hostname !== address.ip_addr
    ? address.hostname
    : `worker ${address.worker_id}`
}

const SUMMARY_ITEMS: {
  key: keyof TransferTaskSummary
  label: string
  className?: string
  bytes?: boolean
}[] = [
  { key: 'pending', label: 'pending' },
  { key: 'running', label: 'running', className: 'border-sky-500/40 text-sky-400' },
  { key: 'completed', label: 'completed', className: 'border-emerald-500/40 text-emerald-400' },
  { key: 'failed', label: 'failed', className: 'border-red-500/40 text-red-400' },
  { key: 'canceled', label: 'canceled' },
  { key: 'stale', label: 'stale' },
  { key: 'completed_size', label: 'completed size', className: 'text-sky-400', bytes: true },
]

export function TransferDetailRoute() {
  const { jobId = '' } = useParams()
  return <TransferDetailPage key={jobId} jobId={jobId} />
}

function TransferDetailPage({ jobId }: { jobId: string }) {
  const navigate = useNavigate()
  const location = useLocation()
  const [searchParams, setSearchParams] = useSearchParams()
  // The list page hands its filter query to the detail route so "Transfers"
  // returns to the filtered list instead of resetting it.
  const transfersSearch =
    (location.state as { transfersSearch?: string } | null)?.transfersSearch ?? ''
  const [job, setJob] = useState<TransferJob | null>(null)
  const [summary, setSummary] = useState<TransferTaskSummary | null>(null)
  const [tasks, setTasks] = useState<TransferTask[]>([])
  const [jobWorkers, setJobWorkers] = useState<TransferWorkerAddress[]>([])
  const [loaded, setLoaded] = useState(false)
  const [notice, setNotice] = useState('')
  const [taskPageIndex, setTaskPageIndex] = useState(0)
  const [taskPageTokens, setTaskPageTokens] = useState<(string | null)[]>([null])
  const [nextTaskPageToken, setNextTaskPageToken] = useState<string | null>(null)
  const [taskFilters, setTaskFilters] = useState<TaskFilters>(() => taskFiltersFromParams(searchParams))
  const [appliedTaskFilters, setAppliedTaskFilters] = useState<TaskFilters>(() =>
    taskFiltersFromParams(searchParams),
  )
  const [refreshKey, setRefreshKey] = useState(0)

  useEffect(() => {
    let cancelled = false
    api
      .transferJob(jobId, {
        limit: TASK_PAGE_SIZE,
        page_token: taskPageTokens[taskPageIndex],
        path: appliedTaskFilters.path || undefined,
        state: appliedTaskFilters.state || undefined,
        worker: appliedTaskFilters.worker || undefined,
      })
      .then(data => {
        if (!cancelled) {
          setJob(data.job)
          setSummary(data.task_summary)
          setTasks(data.tasks ?? [])
          setJobWorkers(data.task_workers ?? [])
          setNextTaskPageToken(data.next_page_token ?? null)
        }
      })
      .catch(() => {})
      .finally(() => {
        if (!cancelled) {
          setLoaded(true)
        }
      })
    return () => {
      cancelled = true
    }
  }, [jobId, taskPageIndex, taskPageTokens, appliedTaskFilters, refreshKey])

  // A finished job only changes through a retry, so polling it is pointless.
  const autoRefresh = useCallback(() => {
    if (job && isTerminalState(job.state)) {
      return
    }
    setRefreshKey(key => key + 1)
  }, [job])
  useAutoRefreshEffect(autoRefresh)

  const refresh = () => {
    setNotice('')
    setRefreshKey(key => key + 1)
  }

  const nextTaskPage = () => {
    if (!nextTaskPageToken) {
      return
    }
    setTaskPageTokens(tokens => [...tokens.slice(0, taskPageIndex + 1), nextTaskPageToken])
    setTaskPageIndex(index => index + 1)
  }

  const prevTaskPage = () => {
    setTaskPageIndex(index => Math.max(0, index - 1))
  }

  const updateTaskFilter = <K extends keyof TaskFilters>(key: K, value: TaskFilters[K]) => {
    setTaskFilters(previous => ({ ...previous, [key]: value }))
  }

  const resetTaskPage = () => {
    setTaskPageTokens([null])
    setTaskPageIndex(0)
  }

  const applyTaskFilters = (event: FormEvent) => {
    event.preventDefault()
    const applied: TaskFilters = {
      path: taskFilters.path.trim(),
      state: taskFilters.state,
      worker: taskFilters.worker,
    }
    resetTaskPage()
    setTaskFilters(applied)
    setAppliedTaskFilters(applied)
    setSearchParams(taskFiltersToParams(applied), { replace: true })
    setRefreshKey(key => key + 1)
  }

  const clearTaskFilters = () => {
    setTaskFilters(EMPTY_TASK_FILTERS)
    resetTaskPage()
    setAppliedTaskFilters(EMPTY_TASK_FILTERS)
    setSearchParams(new URLSearchParams(), { replace: true })
    setRefreshKey(key => key + 1)
  }

  const cancel = async () => {
    if (!window.confirm(`Cancel transfer ${jobId}?`)) {
      return
    }
    try {
      const result = await api.cancelTransfer(jobId)
      setNotice(`Cancel requested (${result.state})`)
      setRefreshKey(key => key + 1)
    } catch {
      // The shared banner shows the message.
    }
  }

  const retry = async () => {
    if (!window.confirm('Retry this transfer? A new job will be created.')) {
      return
    }
    try {
      const created = await api.retryTransfer(jobId)
      navigate(`/transfers/${encodeURIComponent(created.job_id)}`)
    } catch {
      // The shared banner shows the message.
    }
  }

  if (!job) {
    return (
      <div className="rounded-lg border border-dashed px-6 py-16 text-center text-sm text-muted-foreground">
        {loaded ? 'Transfer job not found.' : 'Loading transfer…'}
      </div>
    )
  }

  const percent = progressPercent(job.progress, job.state)
  const skipped = job.progress.total_files === 0 ? skippedProgressLabel(job) : null
  const taskFiltersActive =
    appliedTaskFilters.path !== '' ||
    appliedTaskFilters.state !== '' ||
    appliedTaskFilters.worker !== ''


  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div className="min-w-0">
          <Link
            to={`/transfers${transfersSearch}`}
            className="inline-flex items-center gap-1 text-xs text-muted-foreground hover:text-sky-400"
          >
            <ArrowLeft className="h-3.5 w-3.5" />
            Transfers
          </Link>
          <h2 className="mt-1 break-all font-mono text-xl font-bold">{job.job_id}</h2>
          <div className="mt-1.5 flex flex-wrap items-center gap-3 text-xs text-muted-foreground">
            <span className="uppercase tracking-wide">{job.kind}</span>
            <TransferStateBadge state={job.state} />
            <span>run {job.run_id}</span>
          </div>
        </div>
        <div className="flex items-center gap-2">
          {canCancel(job.state) && (
            <button
              type="button"
              onClick={cancel}
              className="rounded-md border border-amber-500/40 px-3 py-2 text-sm font-medium text-amber-300 transition-colors hover:bg-amber-500/15"
            >
              Cancel
            </button>
          )}
          {canRetry(job.state) && (
            <button
              type="button"
              onClick={retry}
              className="rounded-md border border-sky-500/40 px-3 py-2 text-sm font-medium text-sky-300 transition-colors hover:bg-sky-500/15"
            >
              Retry
            </button>
          )}
          <button
            type="button"
            onClick={refresh}
            className="inline-flex items-center gap-2 rounded-md bg-sky-500/15 px-3 py-2 text-sm font-medium text-sky-400 transition-colors hover:bg-sky-500/25"
          >
            <RefreshCw className="h-4 w-4" />
            Refresh
          </button>
        </div>
      </div>

      {notice && (
        <div className="rounded-lg border border-sky-500/40 bg-sky-500/10 px-4 py-2.5 text-sm text-sky-300">
          {notice}
        </div>
      )}

      <Card>
        <CardContent className="space-y-3 py-5">
          <div className="flex flex-wrap items-center justify-between gap-2 font-mono text-xs text-muted-foreground">
            <span className="uppercase tracking-widest">Progress</span>
            <span>
              {skipped
                ? `${skipped} · ${percent}%`
                : `${formatBytes(job.progress.loaded_size)} / ${formatBytes(job.progress.total_size)} (${percent}%)`}
            </span>
          </div>
          <div className="h-2 w-full overflow-hidden rounded-full bg-border">
            <div
              className={cn(
                'h-full rounded-full transition-[width] duration-300',
                job.state === 'completed'
                  ? 'bg-emerald-400'
                  : job.state === 'failed'
                    ? 'bg-red-400'
                    : 'bg-sky-400',
              )}
              style={{ width: `${percent}%` }}
            />
          </div>
          {job.progress.message && (
            <p className="text-xs text-muted-foreground">{job.progress.message}</p>
          )}
          {summary && (
            <div className="flex flex-wrap gap-2 pt-1">
              {SUMMARY_ITEMS.map(item => (
                <span
                  key={item.key}
                  className={cn(
                    'rounded-md border bg-secondary/40 px-2 py-0.5 text-xs text-muted-foreground',
                    item.className,
                  )}
                >
                  {item.label}: {item.bytes ? formatBytes(summary[item.key]) : summary[item.key]}
                </span>
              ))}
            </div>
          )}
        </CardContent>
      </Card>

      <Card>
        <CardHeader className="border-b py-4">
          <CardTitle className="text-sm uppercase tracking-widest text-sky-400">Details</CardTitle>
        </CardHeader>
        <CardContent className="grid gap-4 py-5 sm:grid-cols-2 xl:grid-cols-3 min-[1800px]:grid-cols-4">
          <Meta label="Source" value={job.source_path} mono />
          <Meta label="Target" value={job.target_path} mono />
          <Meta label="Submitter" value={job.submitter || '-'} />
          <Meta label="Tenant" value={job.tenant || '-'} />
          <Meta label="Owner" value={job.owner || '-'} />
          <Meta label="Lease epoch" value={job.lease_epoch ?? '-'} />
          <Meta
            label="Lease expires"
            value={job.lease_expire_at ? formatTimestamp(job.lease_expire_at) : '-'}
          />
          <Meta label="Metadata epoch" value={job.cv_metadata_epoch ?? '-'} />
          <Meta label="Created" value={formatTimestamp(job.created_at)} mono />
          <Meta label="Updated" value={formatTimestamp(job.updated_at)} mono />
        </CardContent>
      </Card>

      <Card>
        <CardHeader className="flex-row items-center justify-between border-b py-4">
          <CardTitle className="text-sm uppercase tracking-widest text-sky-400">Tasks</CardTitle>
          {tasks.length > 0 && (
            <Badge variant="muted">Page {taskPageIndex + 1}</Badge>
          )}
        </CardHeader>
        <CardContent className="p-0">
          <form
            onSubmit={applyTaskFilters}
            className="grid gap-3 border-b px-4 py-4 sm:grid-cols-2 lg:grid-cols-4"
          >
            <FilterField label="File name">
              <input
                value={taskFilters.path}
                onChange={event => updateTaskFilter('path', event.target.value)}
                placeholder="path contains…"
                className={filterInputClassName}
              />
            </FilterField>
            <FilterField label="State">
              <select
                value={taskFilters.state}
                onChange={event => updateTaskFilter('state', event.target.value)}
                className={filterInputClassName}
              >
                <option value="">All</option>
                {TASK_FILTER_STATES.map(state => (
                  <option key={state} value={state}>
                    {state}
                  </option>
                ))}
              </select>
            </FilterField>
            <FilterField label="Worker">
              <select
                value={taskFilters.worker}
                onChange={event => updateTaskFilter('worker', event.target.value)}
                className={filterInputClassName}
              >
                <option value="">All</option>
                {jobWorkers.map(worker => (
                  <option key={worker.worker_id} value={workerOptionValue(worker)}>
                    {workerOptionLabel(worker)}
                  </option>
                ))}
                {taskFilters.worker &&
                  !jobWorkers.some(worker => workerOptionValue(worker) === taskFilters.worker) && (
                    <option value={taskFilters.worker}>
                      {/^\d+$/.test(taskFilters.worker)
                        ? `worker ${taskFilters.worker}`
                        : taskFilters.worker}
                    </option>
                  )}
              </select>
            </FilterField>
            <div className="flex items-end gap-2">
              <button
                type="submit"
                className="h-9 flex-1 rounded-md bg-sky-500/20 text-sm font-medium text-sky-300 transition-colors hover:bg-sky-500/30"
              >
                Apply
              </button>
              <button
                type="button"
                onClick={clearTaskFilters}
                className="h-9 rounded-md border px-3 text-sm font-medium text-muted-foreground transition-colors hover:bg-accent hover:text-foreground"
              >
                Reset
              </button>
            </div>
          </form>
          <div className="overflow-x-auto">
            <table className="w-full min-w-[960px] text-sm">
              <thead>
                <tr className="border-b bg-secondary/40 text-xs uppercase tracking-wider text-muted-foreground">
                  <th className="px-4 py-3 text-left">Task</th>
                  <th className="px-4 py-3 text-left">State</th>
                  <th className="px-4 py-3 text-left">Worker</th>
                  <th className="px-4 py-3 text-left">Attempt</th>
                  <th className="px-4 py-3 text-left">Progress</th>
                  <th className="px-4 py-3 text-left">Updated</th>
                  <th className="px-4 py-3 text-left">Message</th>
                </tr>
              </thead>
              <tbody>
                {tasks.length === 0 ? (
                  <tr>
                    <td colSpan={7} className="px-4 py-14 text-center text-muted-foreground">
                      {loaded
                        ? taskFiltersActive
                          ? 'No tasks match the filters'
                          : 'No tasks in this page'
                        : 'Loading tasks…'}
                    </td>
                  </tr>
                ) : (
                  tasks.map(task => {
                    const taskPercent = progressPercent(task.progress)
                    return (
                      <tr key={task.task_id} className="border-b last:border-b-0 hover:bg-accent/40">
                        <td
                          className="px-4 py-3 font-mono text-xs"
                          title={`${task.task_id}\n${task.source_path} -> ${task.target_path}`}
                        >
                          <div className="text-sky-400">{taskLabel(task.task_id)}</div>
                          <div className="max-w-80 truncate text-muted-foreground">{taskFile(task, job)}</div>
                        </td>
                        <td className="px-4 py-3">
                          <TransferStateBadge state={task.state} />
                        </td>
                        <td
                          className="px-4 py-3"
                          title={
                            task.worker_id
                              ? `worker_id: ${task.worker_id}\nworker_session_id: ${task.worker_session_id}`
                              : undefined
                          }
                        >
                          {task.worker_address ? (
                            <>
                              <div className="font-mono text-xs">{workerEndpoint(task)}</div>
                              <div className="text-xs text-muted-foreground">{workerHost(task)}</div>
                            </>
                          ) : (
                            <>
                              <div>{task.worker_id || '-'}</div>
                              <div className="text-xs text-muted-foreground">
                                {task.worker_id ? 'address unavailable' : ''}
                              </div>
                            </>
                          )}
                        </td>
                        <td className="px-4 py-3">
                          {task.attempt_id}
                          {task.retry_count > 0 && (
                            <span className="text-xs text-muted-foreground"> ({task.retry_count} retries)</span>
                          )}
                        </td>
                        <td className="px-4 py-3">
                          <div className="h-1.5 w-full min-w-32 overflow-hidden rounded-full bg-border">
                            <div
                              className="h-full rounded-full bg-sky-400 transition-[width] duration-300"
                              style={{ width: `${taskPercent}%` }}
                            />
                          </div>
                          <div className="mt-1 font-mono text-xs text-muted-foreground">
                            {formatBytes(task.progress.loaded_size)} / {formatBytes(task.progress.total_size)}
                          </div>
                        </td>
                        <td className="whitespace-nowrap px-4 py-3 font-mono text-xs text-muted-foreground">
                          {formatTimestamp(task.updated_at)}
                        </td>
                        <td className="max-w-80 break-words px-4 py-3 text-xs text-muted-foreground">
                          {task.progress.message || '-'}
                        </td>
                      </tr>
                    )
                  })
                )}
              </tbody>
            </table>
          </div>
          <div className="flex items-center justify-end gap-3 border-t px-4 py-3">
            <button
              type="button"
              onClick={prevTaskPage}
              disabled={taskPageIndex === 0}
              className="rounded-md border px-3 py-1.5 text-xs font-medium text-muted-foreground transition-colors hover:bg-accent hover:text-foreground disabled:cursor-not-allowed disabled:opacity-40"
            >
              Previous
            </button>
            <button
              type="button"
              onClick={nextTaskPage}
              disabled={!nextTaskPageToken}
              className="rounded-md border px-3 py-1.5 text-xs font-medium text-muted-foreground transition-colors hover:bg-accent hover:text-foreground disabled:cursor-not-allowed disabled:opacity-40"
            >
              Next
            </button>
          </div>
        </CardContent>
      </Card>
    </div>
  )
}

function FilterField({ label, children }: { label: string; children: ReactNode }) {
  return (
    <label className="flex flex-col gap-1.5">
      <span className="text-xs uppercase tracking-wide text-muted-foreground">{label}</span>
      {children}
    </label>
  )
}

function Meta({
  label,
  value,
  mono,
}: {
  label: string
  value: ReactNode
  mono?: boolean
}) {
  return (
    <div className="min-w-0">
      <div className="text-xs uppercase tracking-wide text-muted-foreground">{label}</div>
      <div className={cn('mt-0.5 break-all text-sm', mono && 'font-mono')}>{value}</div>
    </div>
  )
}
