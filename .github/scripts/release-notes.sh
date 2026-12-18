#!/usr/bin/env bash
# Writes the GitHub release notes of version $1 to stdout:
#   - its section of CHANGELOG.md (`## [<version>]`), if there is one;
#   - the commits since the previous release tag (all commits for the first release);
#   - the downloads and how to install them;
#   - the SHA-256 checksums from $2 (SHA256SUMS), if given.
# Run from the repository root, with the history and tags fetched.
set -euo pipefail

VERSION=${1:?usage: release-notes.sh <version> [SHA256SUMS]}
SUMS=${2:-}
TAG="v$VERSION"
REPO=${GITHUB_REPOSITORY:-thesheepcat/p2p-market-discovery}

# CHANGELOG.md section: from its heading to the next `## ` heading.
SECTION=$(awk -v v="$VERSION" '
    $0 ~ "^## \\[" v "\\]" { found = 1; next }
    found && /^## / { exit }
    found { print }
' CHANGELOG.md 2>/dev/null | sed -e '/./,$!d')

# Previous release: the newest v* tag that is an ancestor of HEAD, other than this one.
PREV=$(git tag --merged HEAD --list 'v*' --sort=-v:refname | grep -vx "$TAG" | head -n1 || true)

if [ -n "$SECTION" ]; then
    printf '%s\n\n' "$SECTION"
else
    echo "::warning::CHANGELOG.md has no section for $VERSION: the release notes list the commits only" >&2
fi

if [ -n "$PREV" ]; then
    printf '## Changes since %s\n\n' "$PREV"
    RANGE="$PREV..HEAD"
else
    printf '## Changes\n\n'
    RANGE=HEAD
fi
git log --no-merges --reverse --format='- %s (%h)' "$RANGE"
echo
if [ -n "$PREV" ]; then
    printf '\n**Full diff:** https://github.com/%s/compare/%s...%s\n' "$REPO" "$PREV" "$TAG"
fi

cat <<EOF

## Downloads

Linux builds for amd64 (x86_64) and arm64 (aarch64), built on Ubuntu 22.04: they run on Ubuntu 22.04 or later and Debian 12 or later.

| File | Contents |
| --- | --- |
| \`p2p-market-discovery_${VERSION}-1_<arch>.deb\` | the daemon, with \`node.example.toml\` in \`/usr/share/doc/p2p-market-discovery/\` |
| \`p2p-market-announcer_${VERSION}-1_<arch>.deb\` | the standalone maker announcer, with \`announcer.example.toml\` in \`/usr/share/doc/p2p-market-announcer/\` |
| \`p2p-market-discovery-${TAG}-linux-<arch>.tar.gz\` | both binaries, the example configurations, the READMEs and the license |
| \`SHA256SUMS\` | checksums of every file above |

Debian / Ubuntu:

\`\`\`sh
sudo apt install ./p2p-market-discovery_${VERSION}-1_amd64.deb      # and ./p2p-market-announcer_${VERSION}-1_amd64.deb for a standalone maker
cp /usr/share/doc/p2p-market-discovery/node.example.toml node.toml   # edit: network mode, Tor, bootstrap peers
p2p-market-discovery --config node.toml
\`\`\`

Any other Linux distribution with glibc 2.35 or later:

\`\`\`sh
tar xzf p2p-market-discovery-${TAG}-linux-amd64.tar.gz && cd p2p-market-discovery-${TAG}-linux-amd64
cp node.example.toml node.toml                                       # edit as above
./p2p-market-discovery --config node.toml
\`\`\`

Check the downloads with \`sha256sum --check --ignore-missing SHA256SUMS\`.
EOF

if [ -n "$SUMS" ] && [ -s "$SUMS" ]; then
    printf '\n```\n%s\n```\n' "$(cat "$SUMS")"
fi
