import { execFileSync } from 'node:child_process'
import { existsSync, realpathSync, statSync } from 'node:fs'
import { basename, dirname, isAbsolute, join, normalize, resolve, sep } from 'node:path'

export function canonical(path) {
  return existsSync(path) ? realpathSync(path) : normalize(path)
}

/** Checks for an existing directory. A path that cannot be examined, such as a symlink loop, is not one. */
export function isDirectory(path) {
  try { return statSync(path).isDirectory() }
  catch { return false }
}

function git(path, ...args) {
  try {
    return execFileSync('git', ['-C', path, ...args], {
      encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 5000
    }).trim()
  } catch { return null }
}

function remoteKey(url) {
  return url?.replace(/^\w+:\/\//, '').replace(/^[^/]*@/, '')
    .replace(/^([^/]+):/, '$1/').replace(/\.git\/?$/, '').replace(/\/$/, '')
}

function repository(path) {
  const parts = git(path, 'rev-parse', '--path-format=absolute', '--show-toplevel', '--git-common-dir')?.split('\n')
  if (!parts || basename(parts[1]) !== '.git') return null
  return { root: canonical(dirname(parts[1])), checkout: canonical(parts[0]) }
}

export function locateProjects(sessions, projects, overrides = new Map(), repos) {
  const byRemote = new Map()
  const cache = new Map()
  function checkout(path) {
    if (!cache.has(path)) cache.set(path, existsSync(path) ? repository(path) : null)
    return cache.get(path)
  }
  function register(root, url) {
    const key = remoteKey(url)
    if (!key) return
    if (!byRemote.has(key)) byRemote.set(key, new Set())
    byRemote.get(key).add(root)
  }
  for (const root of new Set([...projects, ...overrides.values()])) {
    const repo = checkout(root)
    if (repo) register(repo.root, git(root, 'config', '--get', 'remote.origin.url'))
  }
  for (const s of sessions) {
    if (!s.cwd || !isAbsolute(s.cwd)) continue
    const cwd = canonical(s.cwd)
    const path = !checkout(cwd) && s.originCwd && isAbsolute(s.originCwd) ? canonical(s.originCwd) : cwd
    const repo = checkout(path)
    if (repo) {
      s.root = repo.root
      if (repo.checkout !== repo.root) s.worktree = repo.checkout
      register(repo.root, s.remote)
    } else {
      const marker = sep + '.claude' + sep + 'worktrees' + sep
      // The rules for deleted worktrees do not move a scheduled task out of an existing folder.
      if (s.schedule && isDirectory(path)) s.fallback = path
      else if (path.includes(marker)) {
        const parent = canonical(path.split(marker)[0])
        s.root = checkout(parent)?.root ?? parent
        register(s.root, s.remote)
      } else if (!path.includes(sep + '.codex' + sep + 'worktrees' + sep)) {
        s.fallback = path
        if (!existsSync(path)) {
          let ancestor = dirname(path)
          while (ancestor !== dirname(ancestor) && !existsSync(ancestor)) ancestor = dirname(ancestor)
          const parent = checkout(ancestor)
          if (parent) s.root = parent.root
        }
      }
    }
  }
  const normalizedOverrides = new Map(overrides)
  for (const [k, v] of overrides) {
    if (isAbsolute(k)) {
      const norm = resolve(k)
      if (!normalizedOverrides.has(norm)) normalizedOverrides.set(norm, v)
    }
  }
  for (const s of sessions) {
    const keys = [s.cwd, s.cwd && isAbsolute(s.cwd) && resolve(s.cwd), s.remote, ...(s.mapKeys ?? [])]
    const mapped = keys.find(key => normalizedOverrides.has(key))
    const override = normalizedOverrides.get(mapped)
    if (override) {
      s.mapped = mapped
      if (s.root !== override) delete s.worktree
      s.root = override
    }
    if (s.root) continue
    const key = remoteKey(s.remote)
    if (key && repos && !byRemote.has(key)) {
      const [owner, name] = key.split('/').slice(-2)
      if (owner && name && [owner, name].every(part => /^[\w.-]+$/.test(part) && !['.', '..'].includes(part))) {
        for (const path of [join(repos, owner, name), join(repos, name)]) {
          const repo = checkout(path)
          if (repo) register(repo.root, git(repo.root, 'config', '--get', 'remote.origin.url'))
        }
      }
    }
    const candidates = byRemote.get(key)
    s.root = candidates?.size === 1 && !existsSync(s.cwd) ? [...candidates][0] : s.fallback
  }
}
