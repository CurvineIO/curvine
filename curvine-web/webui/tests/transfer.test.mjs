import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import vm from 'node:vm'
import ts from 'typescript'

// Transpile the real TS helpers with the existing compiler and resolve the
// '@/' import from src/lib/format.ts instead of the Vite alias.
function loadTransfer() {
  const formatSource = readFileSync(new URL('../src/lib/format.ts', import.meta.url), 'utf8')
  let source = readFileSync(new URL('../src/lib/transfer.ts', import.meta.url), 'utf8')
  source = source.replace("import { formatBytes } from '@/lib/format'\n", '')
  const compile = code => ts.transpileModule(code, {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022 },
  }).outputText
  const format = { exports: {} }
  vm.runInNewContext(compile(formatSource), format)
  const context = { exports: {}, formatBytes: format.exports.formatBytes }
  vm.runInNewContext(compile(source), context)
  return context.exports
}

const transfer = loadTransfer()

function skippedJob(kind, files, size = 0) {
  return { kind, progress: { skipped_files: files, skipped_size: size } }
}

test('completed jobs render a full bar even when no bytes were planned', () => {
  assert.equal(transfer.progressPercent({ loaded_size: 0, total_size: 0 }, 'completed'), 100)
  assert.equal(transfer.progressPercent({ loaded_size: 10, total_size: 100 }, 'completed'), 100)
  assert.equal(transfer.progressPercent(null, 'completed'), 100)
})

test('active jobs compute percent from planned bytes', () => {
  assert.equal(transfer.progressPercent(null), 0)
  assert.equal(transfer.progressPercent({ loaded_size: 5, total_size: 0 }), 0)
  assert.equal(transfer.progressPercent({ loaded_size: 50, total_size: 200 }, 'running'), 25)
  assert.equal(transfer.progressPercent({ loaded_size: 1, total_size: 3 }, 'running'), 33)
  assert.equal(transfer.progressPercent({ loaded_size: 300, total_size: 200 }, 'running'), 100)
  assert.equal(transfer.progressPercent({ loaded_size: -1, total_size: 200 }, 'running'), 0)
})

test('skippedProgressLabel names cached load files with their size', () => {
  assert.equal(transfer.skippedProgressLabel(skippedJob('load', 0, 0)), null)
  assert.equal(transfer.skippedProgressLabel({ kind: 'load', progress: {} }), null)
  assert.equal(
    transfer.skippedProgressLabel(skippedJob('load', 7, 1536)),
    '7 files already cached (1.5 KB)',
  )
})

test('skippedProgressLabel reports resync skips without claiming they are cached', () => {
  assert.equal(transfer.skippedProgressLabel(skippedJob('resync', 0, 0)), null)
  assert.equal(
    transfer.skippedProgressLabel(skippedJob('resync', 3, 999)),
    '3 entries skipped',
  )
})
