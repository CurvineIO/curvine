import { useCallback, useEffect, useMemo, useRef, useState, type FormEvent } from 'react'
import { FileText, Folder, FolderOpen, Navigation, SearchX, ChevronRight, Plus, RefreshCw } from 'lucide-react'
import { Link, useNavigate, useSearchParams } from 'react-router-dom'
import { MountFormDialog } from '@/components/mount-form-dialog'
import { Badge } from '@/components/ui/badge'
import { Card, CardContent, CardHeader, CardTitle } from '@/components/ui/card'
import { Dialog } from '@/components/ui/dialog'
import { api } from '@/lib/api'
import { useAutoRefreshEffect } from '@/lib/auto-refresh'
import { formatBytes, formatCount, formatDuration, formatTimestamp } from '@/lib/format'
import type { FileStatus, MountInfo, Overview, ResyncTask } from '@/lib/types'
import { cn } from '@/lib/utils'

/** Keeps `/` readable in the query string while still escaping anything else. */
function pathLink(page: string, path: string): string {
  return `${page}?path=${encodeURIComponent(path).replace(/%2F/g, '/')}`
}

function normalizePath(path: string): string {
  return path.replace('//', '/')
}

/** Mount paths are matched without trailing slashes; the root stays `/`. */
function mountKey(path: string): string {
  return path.replace(/\/+$/, '') || '/'
}

/** Matches the backend glob heuristic (`parse_glob_pattern`): such paths return
 * a full, unpaginated listing, so the browser must not slice or page them. */
function isGlobPath(path: string): boolean {
  return /[*?[{\\]/.test(path)
}

function fileName(path: string): string {
  if (!path) {
    return ''
  }
  const parts = path.split('/')
  return parts[parts.length - 1] || parts[parts.length - 2] || path
}

/** Splits a path into clickable ancestors, from the root down to the current directory. */
function breadcrumbs(path: string): { label: string; path: string }[] {
  const parts = path.split('/').filter(Boolean)
  const crumbs = [{ label: 'Root', path: '/' }]
  let current = ''
  for (const part of parts) {
    current += `/${part}`
    crumbs.push({ label: part, path: current })
  }
  return crumbs
}

/** Entries per page; one extra entry is fetched to detect whether more exist. */
const PAGE_SIZE = 100

export function BrowsePage() {
  const [searchParams] = useSearchParams()
  const navigate = useNavigate()
  const currentPath = searchParams.get('path') || '/'
  const [pathInput, setPathInput] = useState(currentPath)
  const [items, setItems] = useState<FileStatus[]>([])
  const [hasMore, setHasMore] = useState(false)
  const [loading, setLoading] = useState(true)
  const [loadingMore, setLoadingMore] = useState(false)
  const [mounts, setMounts] = useState<MountInfo[]>([])
  const [overview, setOverview] = useState<Overview | null>(null)
  const [infoMount, setInfoMount] = useState<MountInfo | null>(null)
  const [createOpen, setCreateOpen] = useState(false)
  const [editMount, setEditMount] = useState<MountInfo | null>(null)
  const [freePath, setFreePath] = useState<string | null>(null)
  const [resyncTasks, setResyncTasks] = useState<ResyncTask[]>([])
  // Mirrors readable from callbacks whose identity must stay stable.
  const pathRef = useRef(currentPath)
  const loadedRef = useRef(0)
  const loadingMoreRef = useRef(false)
  // Bumped per navigation and per reload so stale responses are discarded.
  const visitRef = useRef(0)
  const loadSeqRef = useRef(0)

  useEffect(() => {
    setPathInput(currentPath)
  }, [currentPath])

  // (Re)loads the already-loaded range in one request, so auto-refresh keeps
  // the visible pages current without fetching the whole directory again.
  const load = useCallback(() => {
    if (loadingMoreRef.current) {
      return
    }
    const path = currentPath
    const visit = visitRef.current
    const seq = ++loadSeqRef.current
    const pageSize = Math.max(PAGE_SIZE, loadedRef.current)
    setLoading(true)
    api
      .browse(path, { limit: pageSize + 1 })
      .then(page => {
        if (visitRef.current !== visit || pathRef.current !== path || loadSeqRef.current !== seq) {
          return
        }
        const more = !isGlobPath(path) && page.length > pageSize
        const visible = more ? page.slice(0, pageSize) : page
        loadedRef.current = visible.length
        setItems(visible)
        setHasMore(more)
        setLoading(false)
      })
      .catch(() => {
        if (visitRef.current === visit && pathRef.current === path && loadSeqRef.current === seq) {
          setLoading(false)
        }
      })
  }, [currentPath])

  useEffect(() => {
    visitRef.current += 1
    pathRef.current = currentPath
    loadedRef.current = 0
    loadingMoreRef.current = false
    setItems([])
    setHasMore(false)
    setLoadingMore(false)
    load()
  }, [load, currentPath])
  // Mount table, resync tasks + write gate; quiet so older masters without
  // these APIs do not raise the shared error banner.
  const loadMeta = useCallback(() => {
    api.mounts({ quiet: true }).then(setMounts).catch(() => {})
    api.overview().then(setOverview).catch(() => {})
    api.resyncStatus({ quiet: true }).then(setResyncTasks).catch(() => {})
  }, [])

  useEffect(() => {
    loadMeta()
  }, [loadMeta])

  // A resync keeps running server-side after the POST returns, and the global
  // auto-refresh is off by default, so poll the task table while anything is
  // running to keep the panel current.
  const resyncRunning = resyncTasks.some(task => task.state === 'running')
  useEffect(() => {
    if (!resyncRunning) {
      return
    }
    const timer = window.setInterval(() => {
      api.resyncStatus({ quiet: true }).then(setResyncTasks).catch(() => {})
    }, 2000)
    return () => window.clearInterval(timer)
  }, [resyncRunning])

  const refresh = useCallback(() => {
    load()
    loadMeta()
  }, [load, loadMeta])
  useAutoRefreshEffect(refresh)

  const mountByPath = useMemo(
    () => new Map<string, MountInfo>(mounts.map(mount => [mountKey(mount.cv_path), mount])),
    [mounts],
  )
  const writeEnabled = overview?.web_write_enabled === true && overview.master_state === 'Active'

  const loadMore = () => {
    if (items.length === 0 || loading || loadingMore) {
      return
    }
    const path = currentPath
    const visit = visitRef.current
    const startAfter = items[items.length - 1].name
    loadingMoreRef.current = true
    setLoadingMore(true)
    api
      .browse(path, { limit: PAGE_SIZE + 1, startAfter })
      .then(page => {
        if (visitRef.current !== visit || pathRef.current !== path) {
          return
        }
        const more = page.length > PAGE_SIZE
        const visible = more ? page.slice(0, PAGE_SIZE) : page
        const next = [...items, ...visible]
        loadedRef.current = next.length
        setItems(next)
        setHasMore(more)
      })
      .catch(() => {})
      .finally(() => {
        if (visitRef.current === visit && pathRef.current === path) {
          loadingMoreRef.current = false
          setLoadingMore(false)
        }
      })
  }

  const submit = (event: FormEvent) => {
    event.preventDefault()
    const next = pathInput.trim() || '/'
    if (next === currentPath) {
      load()
      return
    }
    navigate(pathLink('/browse', next))
  }

  return (
    <div className="space-y-6">
      <Card>
        <CardHeader className="flex-row flex-wrap items-center justify-between gap-4">
          <CardTitle className="flex items-center gap-3 text-base">
            <FolderOpen className="h-5 w-5 text-sky-400" />
            File system browser
          </CardTitle>
          <div className="flex items-center gap-2">
            <Link
              to={pathLink('/browse', '/')}
              className="inline-flex items-center gap-2 rounded-md bg-emerald-500/15 px-4 py-2 text-sm font-medium text-emerald-400 transition-colors hover:bg-emerald-500/25"
            >
              🏠 Root
            </Link>
            {writeEnabled && (
              <button
                type="button"
                onClick={() => setCreateOpen(true)}
                className="inline-flex items-center gap-2 rounded-md bg-sky-500/15 px-4 py-2 text-sm font-medium text-sky-400 transition-colors hover:bg-sky-500/25"
              >
                <Plus className="h-4 w-4" />
                New Mount
              </button>
            )}
          </div>
        </CardHeader>
        <CardContent>
          <form onSubmit={submit} className="flex flex-wrap items-center gap-3">
            <label className="text-xs uppercase tracking-widest text-muted-foreground" htmlFor="browse-path">
              Current path
            </label>
            <div className="flex min-w-64 flex-1 gap-3">
              <input
                id="browse-path"
                value={pathInput}
                onChange={event => setPathInput(event.target.value)}
                placeholder="Enter file system path..."
                className="h-10 w-full rounded-md border bg-secondary/40 px-3 font-mono text-sm outline-none placeholder:text-muted-foreground/70 focus:border-sky-500/60 focus:ring-2 focus:ring-sky-500/20"
              />
              <button
                type="submit"
                className="inline-flex shrink-0 items-center gap-2 rounded-md bg-sky-500/15 px-4 text-sm font-medium text-sky-400 transition-colors hover:bg-sky-500/25"
              >
                <Navigation className="h-4 w-4" />
                Navigate
              </button>
            </div>
          </form>
          <nav aria-label="Breadcrumb" className="mt-4 flex flex-wrap items-center gap-1 border-t pt-3 font-mono text-sm">
            {breadcrumbs(currentPath).map((crumb, index, all) => {
              const isLast = index === all.length - 1
              return (
                <span key={crumb.path} className="flex items-center gap-1">
                  {index > 0 && <ChevronRight className="h-3.5 w-3.5 shrink-0 text-muted-foreground/60" />}
                  {isLast ? (
                    <span className="max-w-[18rem] truncate font-semibold">{crumb.label}</span>
                  ) : (
                    <Link
                      to={pathLink('/browse', crumb.path)}
                      title={crumb.path}
                      className="max-w-[14rem] truncate rounded px-1 text-sky-400 transition-colors hover:bg-sky-500/10 hover:underline"
                    >
                      {crumb.label}
                    </Link>
                  )}
                </span>
              )
            })}
          </nav>
        </CardContent>
      </Card>

      <Card>
        <CardHeader className="flex-row flex-wrap items-center justify-between gap-3 border-b">
          <CardTitle className="text-sm font-medium text-muted-foreground">
            {items.length}
            {hasMore ? '+' : ''} items
          </CardTitle>
          <span className="truncate font-mono text-xs text-muted-foreground">{currentPath}</span>
        </CardHeader>
        <CardContent className="p-4">
          {loading && items.length === 0 ? (
            <div className="flex flex-col items-center gap-2 px-6 py-16 text-center">
              <span className="text-sm text-muted-foreground">Loading…</span>
            </div>
          ) : items.length > 0 ? (
            <>
              <div className="grid grid-cols-[repeat(auto-fill,minmax(17rem,1fr))] gap-4">
                {items.map(item => (
                  <FileCard
                    key={item.id}
                    item={item}
                    mount={item.is_dir ? mountByPath.get(mountKey(item.path)) : undefined}
                    onInfo={setInfoMount}
                    onFree={writeEnabled ? setFreePath : undefined}
                  />
                ))}
              </div>
              {hasMore && (
                <div className="mt-4 flex justify-center">
                  <button
                    type="button"
                    onClick={loadMore}
                    disabled={loadingMore || loading}
                    className="inline-flex items-center gap-2 rounded-md bg-sky-500/15 px-4 py-2 text-sm font-medium text-sky-400 transition-colors hover:bg-sky-500/25 disabled:cursor-not-allowed disabled:opacity-60"
                  >
                    {loadingMore ? 'Loading…' : 'Load more'}
                  </button>
                </div>
              )}
            </>
          ) : (
            <div className="flex flex-col items-center gap-2 px-6 py-16 text-center">
              <SearchX className="h-8 w-8 text-muted-foreground" />
              <span className="text-sm font-medium">Directory is empty</span>
              <span className="text-xs text-muted-foreground">No files or folders found in this location</span>
            </div>
          )}
        </CardContent>
      </Card>

      {resyncTasks.length > 0 && (
        <Card>
          <CardHeader className="flex-row flex-wrap items-center justify-between gap-3 border-b">
            <CardTitle className="flex items-center gap-3 text-base">
              <RefreshCw className="h-5 w-5 text-sky-400" />
              Resync tasks
            </CardTitle>
            <span className="text-xs text-muted-foreground">
              {resyncTasks.length} task{resyncTasks.length === 1 ? '' : 's'}
            </span>
          </CardHeader>
          <CardContent className="space-y-3 p-4">
            {resyncTasks.map(task => (
              <ResyncTaskCard key={task.cv_path} task={task} />
            ))}
          </CardContent>
        </Card>
      )}

      <MountInfoDialog
        key={infoMount?.cv_path ?? 'closed'}
        mount={infoMount}
        writeEnabled={writeEnabled}
        standbyAddr={overview && overview.master_state !== 'Active' ? overview.active_master_web_addr : null}
        onClose={() => setInfoMount(null)}
        onChanged={refresh}
        onUpdate={mount => {
          setInfoMount(null)
          setEditMount(mount)
        }}
      />

      <FreeDialog
        key={freePath ?? 'closed'}
        path={freePath}
        onClose={() => setFreePath(null)}
        onChanged={refresh}
      />

      {createOpen && (
        <MountFormDialog mount={null} onClose={() => setCreateOpen(false)} onSaved={refresh} />
      )}
      {editMount && (
        <MountFormDialog
          key={editMount.cv_path}
          mount={editMount}
          onClose={() => setEditMount(null)}
          onSaved={refresh}
        />
      )}
    </div>
  )
}

function FileCard({
  item,
  mount,
  onInfo,
  onFree,
}: {
  item: FileStatus
  mount?: MountInfo
  onInfo: (mount: MountInfo) => void
  onFree?: (path: string) => void
}) {
  const name = fileName(item.path)
  const target = pathLink(item.is_dir ? '/browse' : '/blocks', normalizePath(item.path))

  return (
    <div
      className={cn(
        'flex flex-col gap-3 rounded-lg border bg-secondary/30 p-4 transition-colors hover:border-sky-500/40',
        item.is_dir && 'border-sky-500/20',
      )}
    >
      <div className="flex items-center justify-between">
        <span
          className={cn(
            'flex h-10 w-10 items-center justify-center rounded-lg',
            item.is_dir ? 'bg-sky-500/15 text-sky-400' : 'bg-secondary text-muted-foreground',
          )}
        >
          {item.is_dir ? <Folder className="h-5 w-5" /> : <FileText className="h-5 w-5" />}
        </span>
        <div className="flex items-center gap-1.5">
          {mount && (
            <button
              type="button"
              onClick={() => onInfo(mount)}
              title={`Mount info (${mount.ufs_path})`}
              className="rounded-full transition-opacity hover:opacity-75"
            >
              <Badge variant="warning">MOUNT</Badge>
            </button>
          )}
          {item.is_dir && !mount && onFree && (
            <button
              type="button"
              onClick={() => onFree(item.path)}
              title={`Free cached data under ${item.path}`}
              className="rounded-md bg-amber-500/15 px-2 py-1 text-xs font-medium text-amber-300 transition-colors hover:bg-amber-500/25"
            >
              Free
            </button>
          )}
          <Badge variant={item.is_dir ? 'info' : 'muted'}>{item.is_dir ? 'DIR' : 'FILE'}</Badge>
        </div>
      </div>

      <Link
        to={target}
        className={cn(
          'truncate font-mono text-sm font-semibold hover:underline',
          item.is_dir ? 'text-sky-400' : 'text-foreground',
        )}
        title={item.path}
      >
        {name}
      </Link>

      <div className="space-y-1 text-xs">
        {item.is_dir ? (
          <DetailRow label="Children" value={String(item.children_num || 0)} />
        ) : (
          <>
            <DetailRow label="Size" value={formatBytes(item.len)} />
            <DetailRow label="Block size" value={formatBytes(item.block_size)} />
            <DetailRow label="Replicas" value={String(item.replicas || 0)} />
          </>
        )}
      </div>

      <div className="space-y-1 border-t pt-3 text-xs">
        <DetailRow label="Modified" value={formatTimestamp(item.mtime)} />
        {!item.is_dir && (
          <DetailRow
            label="Complete"
            value={item.is_complete ? '✓' : '✗'}
            valueClassName={item.is_complete ? 'text-emerald-400' : 'text-red-400'}
          />
        )}
        {!item.is_dir && item.storage_policy && (
          <DetailRow label="Storage" value={item.storage_policy.storage_type || 'N/A'} />
        )}
      </div>
    </div>
  )
}

function DetailRow({
  label,
  value,
  valueClassName,
  title,
  wrap,
}: {
  label: string
  value: string
  valueClassName?: string
  title?: string
  /** Show the value in full on its own line(s) instead of truncating it. */
  wrap?: boolean
}) {
  if (wrap) {
    return (
      <div className="flex flex-col gap-0.5">
        <span className="uppercase tracking-wide text-muted-foreground">{label}</span>
        <span className={cn('break-all font-mono', valueClassName)} title={title}>
          {value}
        </span>
      </div>
    )
  }
  return (
    <div className="flex items-center justify-between gap-3">
      <span className="uppercase tracking-wide text-muted-foreground">{label}</span>
      <span className={cn('truncate font-mono', valueClassName)} title={title}>
        {value}
      </span>
    </div>
  )
}

/** Mount details with gated Free/Umount/Resync actions; secret property values
 * arrive masked from the master. */
function MountInfoDialog({
  mount,
  writeEnabled,
  standbyAddr,
  onClose,
  onChanged,
  onUpdate,
}: {
  mount: MountInfo | null
  writeEnabled: boolean
  standbyAddr?: string | null
  onClose: () => void
  onChanged: () => void
  onUpdate: (mount: MountInfo) => void
}) {
  const [busy, setBusy] = useState<'free' | 'umount' | 'resync' | null>(null)
  const [recursive, setRecursive] = useState(false)
  const [dryRun, setDryRun] = useState(false)
  const [notice, setNotice] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)
  const boolValue = (value: boolean) => (value ? '✓' : '✗')
  const boolClass = (value: boolean) => (value ? 'text-emerald-400' : 'text-red-400')

  const doFree = () => {
    if (!mount || busy) {
      return
    }
    const scope = recursive ? 'recursively ' : ''
    const effect =
      mount.write_type === 'CacheMode'
        ? 'This removes the Curvine metadata and cached blocks; UFS data is kept and re-listed on the next access.'
        : 'Only the Curvine cache is released; metadata and UFS data are not affected.'
    if (!window.confirm(`Free ${scope}under ${mount.cv_path}? ${effect}`)) {
      return
    }
    setBusy('free')
    setNotice(null)
    setError(null)
    api
      .free({ path: mount.cv_path, recursive }, { quiet: true })
      .then(res => {
        setNotice(`Freed ${formatCount(res.inodes)} inodes (${formatBytes(res.bytes)}).`)
        onChanged()
      })
      // The dialog covers the shared banner, so surface the failure inline.
      .catch(err => setError(err instanceof Error ? err.message : String(err)))
      .finally(() => setBusy(null))
  }

  const doUmount = () => {
    if (!mount || busy) {
      return
    }
    if (
      !window.confirm(
        `Unmount ${mount.cv_path}? The mount point is removed from the namespace; UFS data is not affected.`,
      )
    ) {
      return
    }
    setBusy('umount')
    setError(null)
    api
      .umount({ cv_path: mount.cv_path }, { quiet: true })
      .then(() => {
        onChanged()
        onClose()
      })
      // The dialog covers the shared banner, so surface the failure inline.
      .catch(err => setError(err instanceof Error ? err.message : String(err)))
      .finally(() => setBusy(null))
  }

  const doResync = () => {
    if (!mount || busy) {
      return
    }
    setBusy('resync')
    setNotice(null)
    setError(null)
    api
      .resyncSubmit({ cv_path: mount.cv_path, dry_run: dryRun }, { quiet: true })
      .then(res => {
        setNotice(
          `Resync${dryRun ? ' (dry run)' : ''} started for ${res.cv_path}. Progress appears in the Resync tasks panel below.`,
        )
        onChanged()
      })
      // The dialog covers the shared banner, so surface the failure inline.
      .catch(err => setError(err instanceof Error ? err.message : String(err)))
      .finally(() => setBusy(null))
  }

  return (
    <Dialog
      open={mount !== null}
      onClose={onClose}
      title={mount ? `Mount ${mount.cv_path}` : 'Mount info'}
      footer={
        writeEnabled ? (
          <>
            <label
              className="mr-auto flex items-center gap-2 text-xs text-muted-foreground"
              title="Apply Free to the whole subtree"
            >
              <input
                type="checkbox"
                checked={recursive}
                onChange={event => setRecursive(event.target.checked)}
                disabled={busy !== null}
                className="h-3.5 w-3.5 accent-sky-500"
              />
              Recursive
            </label>
            <button
              type="button"
              onClick={() => mount && onUpdate(mount)}
              disabled={busy !== null}
              className="rounded-md bg-sky-500/15 px-4 py-2 text-sm font-medium text-sky-400 transition-colors hover:bg-sky-500/25 disabled:cursor-not-allowed disabled:opacity-60"
            >
              Update
            </button>
            <button
              type="button"
              onClick={doFree}
              disabled={busy !== null}
              className="rounded-md bg-amber-500/15 px-4 py-2 text-sm font-medium text-amber-300 transition-colors hover:bg-amber-500/25 disabled:cursor-not-allowed disabled:opacity-60"
            >
              {busy === 'free' ? 'Freeing…' : 'Free'}
            </button>
            <button
              type="button"
              onClick={doUmount}
              disabled={busy !== null}
              className="rounded-md bg-red-500/15 px-4 py-2 text-sm font-medium text-red-400 transition-colors hover:bg-red-500/25 disabled:cursor-not-allowed disabled:opacity-60"
            >
              {busy === 'umount' ? 'Unmounting…' : 'Umount'}
            </button>
            {mount?.write_type === 'FsMode' && (
              <>
                <label
                  className="flex items-center gap-2 text-xs text-muted-foreground"
                  title="Preview the resync without applying changes"
                >
                  <input
                    type="checkbox"
                    checked={dryRun}
                    onChange={event => setDryRun(event.target.checked)}
                    disabled={busy !== null}
                    className="h-3.5 w-3.5 accent-sky-500"
                  />
                  Dry run
                </label>
                <button
                  type="button"
                  onClick={doResync}
                  disabled={busy !== null}
                  className="rounded-md bg-emerald-500/15 px-4 py-2 text-sm font-medium text-emerald-400 transition-colors hover:bg-emerald-500/25 disabled:cursor-not-allowed disabled:opacity-60"
                >
                  {busy === 'resync' ? 'Starting…' : 'Resync'}
                </button>
              </>
            )}
          </>
        ) : (
          <span className="mr-auto text-xs text-muted-foreground">
            {standbyAddr
              ? `Read-only: web writes are served by the active master (${standbyAddr}).`
              : 'Read-only: web writes are disabled on this master.'}
          </span>
        )
      }
    >
      {mount && (
        <div className="space-y-4">
          {notice && (
            <p className="rounded-md border border-emerald-500/40 bg-emerald-500/10 px-3 py-2 text-xs text-emerald-400">
              {notice}
            </p>
          )}
          {error && (
            <p
              role="alert"
              className="rounded-md border border-red-500/40 bg-red-500/10 px-3 py-2 text-xs text-red-300"
            >
              {error}
            </p>
          )}
          <div className="space-y-1 text-xs">
            <DetailRow label="Curvine path" value={mount.cv_path} title={mount.cv_path} wrap />
            <DetailRow label="UFS path" value={mount.ufs_path} title={mount.ufs_path} wrap />
            <DetailRow label="Mount ID" value={String(mount.mount_id)} />
            <DetailRow label="Write type" value={mount.write_type} />
            <DetailRow label="Access mode" value={mount.access_mode} />
            <DetailRow label="Provider" value={mount.provider ?? 'N/A'} />
            <DetailRow label="Storage type" value={mount.storage_type ?? 'N/A'} />
            <DetailRow
              label="Block size"
              value={mount.block_size === null ? 'N/A' : formatBytes(mount.block_size)}
            />
            <DetailRow label="Replicas" value={mount.replicas === null ? 'N/A' : String(mount.replicas)} />
            <DetailRow label="TTL" value={formatDuration(mount.ttl_ms)} />
            <DetailRow label="TTL action" value={mount.ttl_action} />
            <DetailRow
              label="Read verify UFS"
              value={boolValue(mount.read_verify_ufs)}
              valueClassName={boolClass(mount.read_verify_ufs)}
            />
            <DetailRow
              label="Auto cache"
              value={boolValue(mount.auto_cache)}
              valueClassName={boolClass(mount.auto_cache)}
            />
            <DetailRow
              label="Write cache"
              value={boolValue(mount.write_cache)}
              valueClassName={boolClass(mount.write_cache)}
            />
          </div>
          <div>
            <p className="mb-2 text-xs uppercase tracking-widest text-muted-foreground">
              Properties (secrets masked)
            </p>
            {Object.keys(mount.properties).length === 0 ? (
              <p className="text-xs text-muted-foreground">No properties</p>
            ) : (
              <div className="overflow-hidden rounded-md border font-mono text-xs">
                {Object.entries(mount.properties).map(([key, value]) => (
                  <div
                    key={key}
                    className="flex items-center justify-between gap-3 border-b px-3 py-1.5 last:border-b-0"
                  >
                    <span className="shrink-0 text-muted-foreground">{key}</span>
                    <span className="truncate" title={value}>
                      {value}
                    </span>
                  </div>
                ))}
              </div>
            )}
          </div>
        </div>
      )}
    </Dialog>
  )
}

/** Free cached data under a browsed directory (mount subdirectories included).
 * Mirrors `cv free`: on a cache-mode mount it removes Curvine metadata and
 * cached blocks (UFS data is kept); elsewhere it only releases cached blocks. */
function FreeDialog({
  path,
  onClose,
  onChanged,
}: {
  path: string | null
  onClose: () => void
  onChanged: () => void
}) {
  const [busy, setBusy] = useState(false)
  // A directory has no cached blocks of its own, so non-recursive Free would
  // be a no-op; default to releasing the whole subtree.
  const [recursive, setRecursive] = useState(true)
  const [notice, setNotice] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)

  const doFree = () => {
    if (!path || busy) {
      return
    }
    setBusy(true)
    setNotice(null)
    setError(null)
    api
      .free({ path, recursive }, { quiet: true })
      .then(res => {
        setNotice(`Freed ${formatCount(res.inodes)} inodes (${formatBytes(res.bytes)}).`)
        onChanged()
      })
      // The dialog covers the shared banner, so surface the failure inline.
      .catch(err => setError(err instanceof Error ? err.message : String(err)))
      .finally(() => setBusy(false))
  }

  return (
    <Dialog
      open={path !== null}
      onClose={onClose}
      title={path ? `Free ${path}` : 'Free'}
      footer={
        <>
          <label
            className="mr-auto flex items-center gap-2 text-xs text-muted-foreground"
            title="Apply Free to the whole subtree"
          >
            <input
              type="checkbox"
              checked={recursive}
              onChange={event => setRecursive(event.target.checked)}
              disabled={busy}
              className="h-3.5 w-3.5 accent-sky-500"
            />
            Recursive
          </label>
          <button
            type="button"
            onClick={doFree}
            disabled={busy || path === null}
            className="rounded-md bg-amber-500/15 px-4 py-2 text-sm font-medium text-amber-300 transition-colors hover:bg-amber-500/25 disabled:cursor-not-allowed disabled:opacity-60"
          >
            {busy ? 'Freeing…' : 'Free'}
          </button>
        </>
      }
    >
      <div className="space-y-4">
        {notice && (
          <p className="rounded-md border border-emerald-500/40 bg-emerald-500/10 px-3 py-2 text-xs text-emerald-400">
            {notice}
          </p>
        )}
        {error && (
          <p
            role="alert"
            className="rounded-md border border-red-500/40 bg-red-500/10 px-3 py-2 text-xs text-red-300"
          >
            {error}
          </p>
        )}
        <p className="text-xs text-muted-foreground">
          Releases cached blocks. On a cache-mode mount this also removes the
          Curvine metadata — UFS data is kept and re-listed on the next access.
          Other paths keep their metadata.
        </p>
      </div>
    </Dialog>
  )
}

/** One entry of the master's resync task table (`GET /api/resync`). */
function ResyncTaskCard({ task }: { task: ResyncTask }) {
  const stateVariant = task.state === 'running' ? 'info' : task.state === 'done' ? 'success' : 'danger'
  return (
    <div className="space-y-2 rounded-lg border bg-secondary/30 p-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="truncate font-mono text-sm font-semibold" title={task.cv_path}>
          {task.cv_path}
        </span>
        <div className="flex items-center gap-1.5">
          <Badge variant="muted">{task.trigger}</Badge>
          <Badge variant={stateVariant}>{task.state}</Badge>
        </div>
      </div>
      <div className="grid grid-cols-2 gap-x-6 gap-y-1 text-xs sm:grid-cols-3">
        <DetailRow label="Scanned" value={formatCount(task.stats.scanned)} />
        <DetailRow label="Same mtime" value={formatCount(task.stats.skip_same_mtime)} />
        <DetailRow label="UFS time zero" value={formatCount(task.stats.skip_ufs_time_zero)} />
        <DetailRow label="Recreated" value={formatCount(task.stats.recreated)} />
        <DetailRow label="Changed" value={formatCount(task.stats.skipped_changed)} />
        <DetailRow
          label="Failed"
          value={formatCount(task.stats.failed)}
          valueClassName={task.stats.failed > 0 ? 'text-red-400' : undefined}
        />
      </div>
      <div className="space-y-1 border-t pt-2 text-xs">
        <DetailRow label="Started" value={formatTimestamp(task.started_at_ms)} />
        <DetailRow label="Finished" value={formatTimestamp(task.finished_at_ms)} />
      </div>
      {task.error && (
        <p className="rounded-md border border-red-500/40 bg-red-500/10 px-3 py-2 text-xs text-red-400">
          {task.error}
        </p>
      )}
    </div>
  )
}
