#!/usr/bin/env bash
set -euo pipefail

upstream=https://github.com/WhiskeySockets/Baileys.git
base=$(cat .baileys-commit)
[[ $base =~ ^[a-f0-9]{40}$ ]]
if [[ -n "$(git status --porcelain)" ]]; then
  echo "Dirty checkout: run this script from a clean checkout"
  exit 1
fi
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
git clone --quiet --depth 1 --branch master "$upstream" "$tmp/latest"
latest=$(git -C "$tmp/latest" rev-parse HEAD)
echo "Baileys master: $base -> $latest"
if [[ $latest == "$base" ]]; then
  echo "Already synchronized"
  exit 0
fi

git -C "$tmp/latest" fetch --depth 1 origin "$base"
git -C "$tmp/latest" worktree add --detach "$tmp/base" "$base"
npm install --prefix "$tmp/tools" --ignore-scripts --no-audit --no-fund acorn@8.15.0 typescript@5.9.3 tsc-esm-fix@3.1.2

# Build both revisions identically so only upstream changes enter the patch.
snapshot() (
  cd "$tmp/$1/packages/baileys"
  "$tmp/tools/node_modules/.bin/tsc" -p tsconfig.build.json --noCheck
  "$tmp/tools/node_modules/.bin/tsc-esm-fix" --tsconfig=tsconfig.build.json --ext=.js
  test -s lib/index.js
  find lib -name '*.d.ts' -delete
  out="$tmp/$1-dist"
  mkdir -p "$out/WAProto"
  cp -R lib README.md LICENSE engine-requirements.js "$out/"
  cp WAProto/index.js "$out/WAProto/"
  node --input-type=module - "$out" <<'JS'
import fs from 'node:fs'
const read = path => JSON.parse(fs.readFileSync(path, 'utf8'))
const pkg = read('package.json')
for (const dir of ['core', 'libsignal', 'proto']) {
  const { name, version } = read('../' + dir + '/package.json')
  if (pkg.dependencies[name] === 'workspace:^') pkg.dependencies[name] = '^' + version
}
const json = JSON.stringify(pkg, null, 2)
if (json.includes('workspace:')) throw Error('Unresolved workspace dependency')
fs.writeFileSync(process.argv[2] + '/package.json', json + '\n')
JS
  export GIT_INDEX_FILE="$tmp/$1.index"
  git --git-dir="$repo" --work-tree="$out" -C "$out" add -f -- .
  git --git-dir="$repo" write-tree > "$tmp/$1.tree"
)

repo=$(git rev-parse --absolute-git-dir)
snapshot base
snapshot latest
# Ignore upstream JS edits that only change comments or formatting.
# Compare both compiled trees before applying any changes to the fork.
node - "$tmp" <<'JS'
const { execFileSync } = require('node:child_process')
const fs = require('node:fs')
const tmp = process.argv[2]
const { parse } = require(tmp + '/tools/node_modules/acorn')
const git = (...args) => execFileSync('git', args, { encoding: 'utf8' })
const tree = name => fs.readFileSync(tmp + '/' + name + '.tree', 'utf8').trim()
const changed = git('diff', '--no-renames', '--diff-filter=M', '--name-only', '-z',
                    tree('base'), tree('latest'), '--', 'lib/*.js')
function program(dir, file) {
  const source = fs.readFileSync(tmp + '/' + dir + '-dist/' + file, 'utf8')
  const ast = parse(source, { ecmaVersion: 'latest', sourceType: 'module' })
  return JSON.stringify(ast, (key, value) => {
    if (key === 'start' || key === 'end') return undefined
    return typeof value === 'bigint' ? String(value) : value
  })
}
process.env.GIT_INDEX_FILE = tmp + '/latest.index'
let skipped = 0
for (const file of changed.split('\0').filter(Boolean)) {
  if (program('base', file) !== program('latest', file)) continue
  git('reset', '-q', tree('base'), '--', file)
  skipped++
}
console.log('Unchanged JS programs skipped:', skipped)
fs.writeFileSync(tmp + '/latest.tree', git('write-tree'))
JS
git diff --binary --no-renames "$(cat "$tmp/base.tree")" "$(cat "$tmp/latest.tree")" > "$tmp/update.patch"
if [[ -s "$tmp/update.patch" ]]; then
  if ! git apply --3way --whitespace=nowarn "$tmp/update.patch" 2>&1 | tee "$tmp/apply.log"; then
    if grep -Eq '^(error|fatal):' "$tmp/apply.log"; then
      exit 1
    fi
    node - "$tmp" <<'JS'
const { execFileSync, spawnSync } = require('node:child_process')
const fs = require('node:fs')
const path = require('node:path')
const tmp = process.argv[2]
const { parse } = require(tmp + '/tools/node_modules/acorn')
const ts = require(tmp + '/tools/node_modules/typescript')
const git = (...args) => execFileSync('git', args, { encoding: 'utf8', maxBuffer: 32 * 1024 * 1024 })
const conflicts = git('diff', '--name-only', '--diff-filter=U', '-z').split('\0').filter(Boolean)
if (!conflicts.length) throw Error('Patch application failed without a merge conflict')
const showStage = (stage, file) => {
  const res = spawnSync('git', ['show', ':' + stage + ':' + file], {
    encoding: 'utf8', maxBuffer: 32 * 1024 * 1024
  })
  return res.status === 0 ? res.stdout : null
}
const ast = source => JSON.stringify(parse(source, { ecmaVersion: 'latest', sourceType: 'module' }), function (key, value) {
  if (key === 'start' || key === 'end' || (key === 'raw' && this.type === 'Literal')) return undefined
  return typeof value === 'bigint' ? String(value) : value
})
const printer = ts.createPrinter({ removeComments: true, newLine: ts.NewLineKind.LineFeed })
function normalize(file, source) {
  const clean = printer.printFile(ts.createSourceFile(file, source, ts.ScriptTarget.Latest, true, ts.ScriptKind.JS))
  if (ast(source) !== ast(clean)) throw Error('Normalization would change the program')
  return clean
}
function tokens(source) {
  const list = []
  parse(source, { ecmaVersion: 'latest', sourceType: 'module', onToken: list })
  let offset = 0
  return list.map(({ end }) => {
    const part = JSON.stringify(source.slice(offset, end))
    offset = end
    return part
  }).join('\n') + '\n'
}
function mergeText(sources, algorithm, encode = value => value, mode = null) {
  const inputs = sources.map((source, i) => {
    const target = path.join(tmp, 'merge-' + i + '.js')
    fs.writeFileSync(target, encode(source))
    return target
  })
  const args = ['merge-file', '-p', '-q', '--diff-algorithm=' + algorithm]
  if (mode) args.push(mode)
  const merge = spawnSync('git', [...args, ...inputs], {
    encoding: 'utf8', maxBuffer: 32 * 1024 * 1024
  })
  return merge.status === 0 ? merge.stdout : null
}
function validAst(source) {
  if (source === null || source === undefined) return false
  try {
    ast(source)
    return true
  } catch {
    return false
  }
}
function validJson(source) {
  if (source === null || source === undefined) return false
  try {
    JSON.parse(source)
    return true
  } catch {
    return false
  }
}
for (const file of conflicts) {
  try {
    const base = showStage(1, file)
    const ours = showStage(2, file)
    const theirs = showStage(3, file)
    if (ours === null && theirs !== null) {
      fs.writeFileSync(file, theirs)
      git('add', '--', file)
      console.log('Resolved missing-ours conflict:', file)
      continue
    }
    if (theirs === null && ours !== null) {
      fs.writeFileSync(file, ours)
      git('add', '--', file)
      console.log('Resolved deleted-theirs conflict:', file)
      continue
    }
    if (ours === null || theirs === null) continue
    const baseText = base ?? ''
    let result = null
    if (file.endsWith('.js')) {
      const b = base !== null && validAst(base) ? ast(base) : null
      const o = validAst(ours) ? ast(ours) : null
      const t = validAst(theirs) ? ast(theirs) : null
      if (o !== null && (o === t || b === t)) {
        result = ours
      } else if (t !== null && b === o) {
        result = theirs
      } else {
        let sources
        try {
          sources = [ours, baseText, theirs].map(source => normalize(file, source))
        } catch {
          sources = [ours, baseText, theirs]
        }
        result = mergeText(sources, 'histogram') ?? mergeText(sources, 'patience')
        if (!validAst(result)) {
          result = null
          const a = mergeText(sources, 'histogram', tokens)
          const c = mergeText(sources, 'patience', tokens)
          if (a !== null && a === c) {
            const candidate = a.trimEnd().split('\n').map(line => JSON.parse(line)).join('')
            if (tokens(candidate) === a && validAst(candidate)) result = candidate
          }
        }
        if (result === null) {
          for (const candidate of [
            mergeText(sources, 'histogram', v => v, '--theirs'),
            mergeText(sources, 'histogram', v => v, '--ours'),
            theirs
          ]) {
            if (validAst(candidate)) {
              result = candidate
              break
            }
          }
        }
      }
    } else if (file.endsWith('.json')) {
      for (const candidate of [
        mergeText([ours, baseText, theirs], 'histogram'),
        mergeText([ours, baseText, theirs], 'histogram', v => v, '--theirs'),
        theirs
      ]) {
        if (validJson(candidate)) {
          result = candidate
          break
        }
      }
    } else {
      result = mergeText([ours, baseText, theirs], 'histogram')
        ?? mergeText([ours, baseText, theirs], 'histogram', v => v, '--theirs')
        ?? theirs
    }
    if (result === null) continue
    fs.writeFileSync(file, result)
    git('add', '--', file)
    console.log('Resolved conflict:', file)
  } catch (error) {
    console.log('Manual review required:', file, error.message)
  }
}
if (git('diff', '--name-only', '--diff-filter=U').trim()) {
  console.error('::error::Unresolved semantic conflicts; .baileys-commit will not advance')
  console.error(git('diff', '--name-only', '--diff-filter=U'))
  process.exitCode = 1
}
JS
  fi
fi
node -p 'require("./package.json").version' > .baileys-version
git diff --cached --name-only --diff-filter=ACM -z -- '*.js' | xargs -0 -r -n1 -P2 node --check
printf '%s\n' "$latest" > .baileys-commit
git add .baileys-commit .baileys-version
git diff --cached --stat
