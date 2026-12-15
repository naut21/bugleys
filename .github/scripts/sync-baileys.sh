#!/usr/bin/env bash
set -euo pipefail

upstream=https://github.com/WhiskeySockets/Baileys.git
base=$(cat .baileys-commit)
[[ $base =~ ^[a-f0-9]{40}$ ]]
git diff --quiet && git diff --cached --quiet || { echo "Dirty checkout"; exit 1; }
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
npm install --prefix "$tmp/tools" --ignore-scripts --no-audit --no-fund typescript@5.9.3 tsc-esm-fix@3.1.2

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
git diff --binary --no-renames "$(cat "$tmp/base.tree")" "$(cat "$tmp/latest.tree")" > "$tmp/update.patch"
if [[ -s "$tmp/update.patch" ]]; then
  if ! git apply --3way --whitespace=nowarn "$tmp/update.patch"; then
    git status --short
    echo "::error::Cannot merge Baileys cleanly. Resolve conflicts before advancing .baileys-commit."
    exit 1
  fi
fi
node -p 'require("./package.json").version' > .baileys-version
git diff --cached --name-only --diff-filter=ACM -z -- '*.js' | xargs -0 -r -n1 -P2 node --check
printf '%s\n' "$latest" > .baileys-commit
git add .baileys-commit .baileys-version
git diff --cached --stat
