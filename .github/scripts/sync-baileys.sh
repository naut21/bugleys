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
    # One-time port of the fork's group cache, retries, pairing and encoder.
    # Never reuse these resolutions on different inputs.
    if [[ $base != 4203cf94bd27257d678c90d38ec49953c852bbdd || $latest != 7910fc0ce39cf2fed3f0dc590fe37de20069859b ]]; then
      git status --short
      echo '::error::Baileys merge failed. Resolve conflicts before advancing .baileys-commit.'
      exit 1
    fi
    python3 - <<'PY'
from pathlib import Path
from subprocess import check_output, run
from textwrap import indent

def git(*args):
    return check_output(['git', *args]).decode()

files = ['Socket/groups', 'Socket/messages-recv', 'Socket/messages-send',
         'Socket/socket', 'Utils/decode-wa-message', 'WABinary/encode']
paths = ['lib/' + name + '.js' for name in files]
if git('diff', '--name-only', '--diff-filter=U').splitlines() != paths:
    raise SystemExit('Unexpected conflicts')
expected = 'cf40c856e7b6 935a0d86c223 108f8364a540 fc9ec5397763 0ab9465696d7 e9c241381235'
if [git('rev-parse', ':2:' + p)[:12] for p in paths] != expected.split():
    raise SystemExit('Fork changed since review')

def block(s, start, end):
    i = s.index(start)
    return s[i:s.index(end, i + len(start))]

def edit(a, b):
    global s
    if s.count(a) != 1:
        raise SystemExit('Unexpected context in ' + path + ': ' + a[:60])
    s = s.replace(a, b)

for name, path in zip(files, paths):
    old = git('show', ':2:' + path)
    s = git('show', ':3:' + path)
    if name == 'Socket/groups':
        s = ''.join(old.splitlines(True)[:2]) + s
        start = '    const groupQuery ='
        edit(block(s, start, '    const groupMetadata ='), block(old, start, '    const fetchMetadata ='))
        edit('const groupMetadata = async', 'const fetchMetadata = async')
        end = '    const groupFetchAllParticipating ='
        edit(end, block(old, '    const ttl =', end) + end)
    elif name == 'Socket/messages-recv':
        end = '    const msgRetryCache ='
        queue = block(old, '    const groupRetries =', end)
        edit(block(s, '    const attemptRetryRequest =', end), queue.replace('sendMessageAck(job[0], NACK_REASONS.UnhandledError)', 'sendMessageAck(job[0])'))
        edit('if (!retrySent && ws.isOpen)', 'if (retrySent === false && ws.isOpen)')
        for event in ['Socket', 'Connection']:
            hook = 'register' + event + 'EndHandler(() => {'
            edit(hook, hook + '\n        clearGroupRetryDelays();')
    elif name == 'Socket/messages-send':
        s = old.splitlines(True)[0] + s
        end = '    const resolveGroupDirectRecipients ='
        edit(end, block(old, '    const groupSendCache =', end) + end)
        edit('const getUSyncDevices = async (jids, useCache, ignoreZeroDevices) => {',
             'const getUSyncDevices = async (jids, useCache, ignoreZeroDevices, cacheJid) => {')
        parse = block(s, '        const requests = jids', '        let mgetDevices;')
        edit(parse, """        const parse = jids => {
            const deviceResults = [];
""" + indent(parse, '    ') + """            return { requests, explicit: deviceResults };
        };
        const { requests, explicit } = cacheJid && groupSendCache
            ? groupSendCache.prepare(cacheJid, jids, parse) : parse(jids);
        deviceResults.push(...explicit);
""")
        edit('await (async () => {', 'let groupWatch;\n        await (async () => {')
        start = '                const [groupResult, memoryResult]'
        edit(block(s, start, '                    })(),') + '                    })(),', """                const allowCache = isGroup && !groupDirectReceivers && useCachedGroupMetadata;
                if (isGroup) groupWatch = groupSendCache?.watch(jid);
                const [groupResult, memoryResult] = await Promise.allSettled([
                    isGroup ? getGroupMetadataForSend(jid, allowCache) : undefined,""")
        edit('const groupData = groupResult.value;', """let groupData = groupResult.value;
                if (groupWatch?.changed) {
                    groupWatch.changed = false;
                    groupData = await getGroupMetadataForSend(jid);
                }""")
        edit('getUSyncDevices(participantsList, !!useUserDevicesCache, false)', 'getUSyncDevices(participantsList, !!useUserDevicesCache, false, allowCache ? jid : undefined)')
        edit('            if (trackParentAck) {\n                await sendWithAckTracking(stanza, !!awaitServerAck, true);', """            if (groupWatch?.changed)
                throw new Boom('Group changed while preparing message', { statusCode: 409 });
            if (trackParentAck) {
                await sendWithAckTracking(stanza, !!awaitServerAck, true);""")
        edit('        })();\n        return msgId;', '        })().finally(() => groupWatch?.done());\n        return msgId;')
    elif name == 'Socket/socket':
        start = '        const pairingCode = customPairingCode'
        edit(block(s, start, '            throw'), block(old, start, '            throw'))
    elif name == 'Utils/decode-wa-message':
        end = '                    try {'
        edit(block(s, '                    const decryptionJid =', end), block(old, '                    const groupCipher =', end))
    elif name == 'WABinary/encode':
        start = 'export const encodeBinaryNode ='
        s = s[:s.index(start)] + old[old.index(start):]
        edit('const decodedJid = jidDecode(str);', 'const decodedJid = getLosslessJid(str);')
        edit('const tokenIndex = TOKEN_MAP[str];', 'const tokenIndex = Object.prototype.hasOwnProperty.call(TOKEN_MAP, str) ? TOKEN_MAP[str] : undefined;')
    Path(path).write_text(s)
run(['git', 'add', '--', *paths], check=True)
PY
  fi
fi
node -p 'require("./package.json").version' > .baileys-version
git diff --cached --name-only --diff-filter=ACM -z -- '*.js' | xargs -0 -r -n1 -P2 node --check
printf '%s\n' "$latest" > .baileys-commit
git add .baileys-commit .baileys-version
git diff --cached --stat
