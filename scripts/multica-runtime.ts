// @ts-nocheck
/**
 * OpenClaude Multica Runtime
 *
 * Registers this OpenClaude install as a runtime in Multica, heartbeats it,
 * polls for tasks, and executes each one by spawning `openclaude -p` and
 * reporting the result back.
 *
 * Run:
 *   MULTICA_BASE_URL=https://multica.example.com \
 *   MULTICA_API_KEY=mul_xxx \
 *   MULTICA_WORKSPACE_ID=xxxxxxxx-xxxx-... \
 *   bun run scripts/multica-runtime.ts
 *
 * Optional env:
 *   MULTICA_RUNTIME_NAME       Display name (default: "openclaude")
 *   MULTICA_HEARTBEAT_MS       Heartbeat interval (default: 30000)
 *   MULTICA_CLAIM_MS           Task claim poll interval (default: 5000)
 *   MULTICA_WORKDIR_ROOT       Where per-task tmp dirs are created
 *                              (default: $TMPDIR/openclaude-multica)
 *   OPENCLAUDE_BIN             Path to openclaude binary
 *                              (default: ./bin/openclaude relative to repo)
 *   OPENCLAUDE_EXTRA_ARGS      Extra args passed to openclaude (space-separated)
 */

import { spawn } from 'node:child_process'
import { mkdir, mkdtemp } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

type MulticaRuntime = {
  id?: string
  name: string
  status?: 'active' | 'paused' | 'inactive'
}

type MulticaTask = {
  id: string
  input?: string
  agent_id?: string
}

class MulticaClient {
  constructor(
    private readonly baseUrl: string,
    private readonly pat: string,
    private readonly workspaceId: string,
  ) {}

  private async request<T>(path: string, options: RequestInit = {}): Promise<T> {
    const url = `${this.baseUrl}${path}`
    const headers: Record<string, string> = {
      Authorization: `Bearer ${this.pat}`,
      'X-Workspace-ID': this.workspaceId,
      'Content-Type': 'application/json',
      ...((options.headers as Record<string, string>) || {}),
    }
    if (!options.method) options.method = 'GET'

    let lastError: Error | undefined
    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        const response = await fetch(url, { ...options, headers })
        if (!response.ok) {
          throw new Error(`Multica API ${options.method} ${path} failed: ${response.status} ${response.statusText}`)
        }
        const text = await response.text()
        return (text ? JSON.parse(text) : ({} as T)) as T
      } catch (err) {
        lastError = err as Error
        if (attempt < 2) await new Promise((r) => setTimeout(r, 1000 * 2 ** attempt))
      }
    }
    throw lastError
  }

  registerRuntime(runtime: MulticaRuntime): Promise<MulticaRuntime> {
    return this.request<MulticaRuntime>('/api/runtimes', {
      method: 'POST',
      body: JSON.stringify(runtime),
    })
  }

  getRuntimes(): Promise<MulticaRuntime[]> {
    return this.request<MulticaRuntime[]>('/api/runtimes')
  }

  pingRuntime(runtimeId: string): Promise<void> {
    return this.request(`/api/runtimes/${runtimeId}/ping`, { method: 'POST' }).then(() => undefined)
  }

  async claimTasks(runtimeId: string, opts?: { agent_id?: string; limit?: number }): Promise<MulticaTask[]> {
    const qs = opts ? '?' + new URLSearchParams(opts as Record<string, string>).toString() : ''
    const resp = await this.request<{ task: MulticaTask | null }>(
      `/api/daemon/runtimes/${runtimeId}/tasks/claim${qs}`,
      { method: 'POST' },
    )
    return resp.task ? [resp.task] : []
  }

  startTask(taskId: string): Promise<void> {
    return this.request(`/api/daemon/tasks/${taskId}/start`, { method: 'POST' }).then(() => undefined)
  }

  completeTask(taskId: string, output: string): Promise<void> {
    return this.request(`/api/daemon/tasks/${taskId}/complete`, {
      method: 'POST',
      body: JSON.stringify({ output }),
    }).then(() => undefined)
  }

  reportTaskProgress(taskId: string, output: string): Promise<void> {
    return this.request(`/api/daemon/tasks/${taskId}/progress`, {
      method: 'POST',
      body: JSON.stringify({ output }),
    }).then(() => undefined)
  }
}

type RuntimeOpts = {
  name: string
  heartbeatMs: number
  claimMs: number
  workdirRoot: string
  openclaudeBin: string
  extraArgs: string[]
}

class RuntimeManager {
  private runtimeId?: string
  private heartbeatTimer?: ReturnType<typeof setInterval>
  private claimTimer?: ReturnType<typeof setInterval>
  private running = false
  private busy = false

  constructor(
    private readonly client: MulticaClient,
    private readonly opts: RuntimeOpts,
  ) {}

  async start(): Promise<void> {
    if (this.running) return

    const runtimes = await this.client.getRuntimes()
    const existing = runtimes.find((r) => r.name === this.opts.name)
    if (existing?.id) {
      this.runtimeId = existing.id
      console.log(`[multica] runtime already registered: ${this.runtimeId}`)
    } else {
      const created = await this.client.registerRuntime({ name: this.opts.name, status: 'active' })
      this.runtimeId = created.id
      console.log(`[multica] runtime registered: ${this.runtimeId}`)
    }

    this.running = true

    this.heartbeatTimer = setInterval(() => {
      if (!this.runtimeId) return
      this.client.pingRuntime(this.runtimeId).catch((err) => {
        console.error('[multica] heartbeat failed:', err.message)
      })
    }, this.opts.heartbeatMs)

    this.claimTimer = setInterval(() => {
      if (!this.runtimeId || this.busy) return
      this.busy = true
      this.client
        .claimTasks(this.runtimeId, { limit: 1 })
        .then(async (tasks) => {
          for (const task of tasks) await this.handleTask(task)
        })
        .catch((err) => {
          if (!err.message?.includes('No tasks')) console.error('[multica] claim failed:', err.message)
        })
        .finally(() => {
          this.busy = false
        })
    }, this.opts.claimMs)
  }

  private async handleTask(task: MulticaTask): Promise<void> {
    console.log(`[multica] claimed task ${task.id}`)
    try {
      await this.client.startTask(task.id)
    } catch (err: any) {
      console.warn(`[multica] startTask ${task.id} failed:`, err.message)
    }

    try {
      const output = await this.runOpenClaude(task)
      await this.client.completeTask(task.id, output)
      console.log(`[multica] completed task ${task.id} (${output.length} chars)`)
    } catch (err: any) {
      const msg = `OpenClaude execution failed: ${err.message}`
      console.error(`[multica] ${msg}`)
      try {
        await this.client.reportTaskProgress(task.id, msg)
      } catch {
        // best effort
      }
    }
  }

  private async runOpenClaude(task: MulticaTask): Promise<string> {
    const prompt = task.input?.trim() || `Multica task ${task.id}`
    await mkdir(this.opts.workdirRoot, { recursive: true })
    const cwd = await mkdtemp(join(this.opts.workdirRoot, `task-${task.id}-`))

    const args = ['-p', prompt, '--output-format', 'text', ...this.opts.extraArgs]
    return new Promise((resolveP, rejectP) => {
      const child = spawn(this.opts.openclaudeBin, args, {
        cwd,
        env: process.env,
        stdio: ['ignore', 'pipe', 'pipe'],
      })
      const stdout: Buffer[] = []
      const stderr: Buffer[] = []
      child.stdout.on('data', (chunk) => stdout.push(chunk))
      child.stderr.on('data', (chunk) => stderr.push(chunk))
      child.on('error', rejectP)
      child.on('close', (code) => {
        const out = Buffer.concat(stdout).toString('utf8')
        const err = Buffer.concat(stderr).toString('utf8')
        if (code === 0) {
          resolveP(out || err || '(openclaude produced no output)')
        } else {
          rejectP(new Error(`openclaude exited ${code}: ${err.trim() || out.trim()}`))
        }
      })
    })
  }

  stop(): void {
    this.running = false
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer)
    if (this.claimTimer) clearInterval(this.claimTimer)
  }

  getRuntimeId(): string | undefined {
    return this.runtimeId
  }
}

function requireEnv(name: string): string {
  const v = process.env[name]
  if (!v) {
    console.error(`[multica] missing required env var: ${name}`)
    process.exit(1)
  }
  return v
}

async function main(): Promise<void> {
  const baseUrl = requireEnv('MULTICA_BASE_URL').replace(/\/+$/, '')
  const apiKey = requireEnv('MULTICA_API_KEY')
  const workspaceId = requireEnv('MULTICA_WORKSPACE_ID')

  const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..')
  const defaultBin = join(repoRoot, 'bin', 'openclaude')

  const opts: RuntimeOpts = {
    name: process.env.MULTICA_RUNTIME_NAME || 'openclaude',
    heartbeatMs: Number(process.env.MULTICA_HEARTBEAT_MS) || 30_000,
    claimMs: Number(process.env.MULTICA_CLAIM_MS) || 5_000,
    workdirRoot: process.env.MULTICA_WORKDIR_ROOT || join(tmpdir(), 'openclaude-multica'),
    openclaudeBin: process.env.OPENCLAUDE_BIN || defaultBin,
    extraArgs: (process.env.OPENCLAUDE_EXTRA_ARGS || '').split(/\s+/).filter(Boolean),
  }

  const client = new MulticaClient(baseUrl, apiKey, workspaceId)
  const manager = new RuntimeManager(client, opts)

  console.log(`[multica] starting OpenClaude runtime "${opts.name}" -> ${baseUrl}`)
  await manager.start()
  console.log(`[multica] runtime up. heartbeat=${opts.heartbeatMs}ms claim=${opts.claimMs}ms`)

  const shutdown = (signal: string) => {
    console.log(`[multica] received ${signal}, shutting down`)
    manager.stop()
    process.exit(0)
  }
  process.on('SIGINT', () => shutdown('SIGINT'))
  process.on('SIGTERM', () => shutdown('SIGTERM'))
}

void main().catch((err) => {
  console.error('[multica] fatal:', err)
  process.exit(1)
})
