#!/usr/bin/env bash
set -euo pipefail

#
# publish-oss.sh — Publish a cleaned copy of rabbitmq-katas to the
# Algorisys public OSS mirror.
#
# Default target: https://github.com/algorisys-oss/rabbitmq-katas
#
# What this script does:
#   1. git archive HEAD into a temp dir (only tracked files, no .git)
#   2. Read .ossignore and remove every listed path from the temp dir
#   3. Print a summary tree (dry-run mode)
#   4. With --push: clone the OSS remote, replace its tree with the cleaned
#      snapshot, commit, and push to OSS_BRANCH
#
# Usage:
#   ./scripts/publish-oss.sh                                         # dry-run (default)
#   ./scripts/publish-oss.sh --push                                  # push to default OSS remote
#   OSS_REMOTE=git@github.com:algorisys-oss/rabbitmq-katas.git \
#       ./scripts/publish-oss.sh --push                              # override remote (e.g. SSH)
#   OSS_BRANCH=main OSS_MESSAGE="Initial public release" \
#       ./scripts/publish-oss.sh --push                              # custom commit message
#

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# --- Configuration -----------------------------------------------------------

OSS_REMOTE="${OSS_REMOTE:-https://github.com/algorisys-oss/rabbitmq-katas.git}"
OSS_BRANCH="${OSS_BRANCH:-main}"                  # branch to push to on OSS remote
OSS_MESSAGE="${OSS_MESSAGE:-}"                    # custom commit message (optional)
OSSIGNORE_FILE="$REPO_ROOT/.ossignore"            # list of paths to exclude
DRY_RUN=true

if [[ "${1:-}" == "--push" ]]; then
    DRY_RUN=false
fi

# --- Helpers ------------------------------------------------------------------

info()  { printf "\033[1;34m=> %s\033[0m\n" "$*"; }
warn()  { printf "\033[1;33m=> %s\033[0m\n" "$*"; }
error() { printf "\033[1;31m=> %s\033[0m\n" "$*"; exit 1; }

# --- Validate -----------------------------------------------------------------

if [[ "$DRY_RUN" == false && -z "$OSS_REMOTE" ]]; then
    error "OSS_REMOTE is not set. Export it or pass it inline:\n  OSS_REMOTE=https://github.com/algorisys-oss/rabbitmq-katas.git $0 --push"
fi

if [[ ! -f "$OSSIGNORE_FILE" ]]; then
    error ".ossignore not found at $OSSIGNORE_FILE"
fi

# --- Create temp working copy ------------------------------------------------

WORK_DIR="$(mktemp -d)"
trap 'rm -rf "$WORK_DIR"' EXIT

info "Creating working copy in $WORK_DIR"
# Use git archive of HEAD to get a clean copy without .git or ignored files
git -C "$REPO_ROOT" archive HEAD | tar -x -C "$WORK_DIR"

# --- Read .ossignore and remove listed paths ----------------------------------

info "Removing paths listed in .ossignore"
removed_count=0
skipped_count=0
while IFS= read -r line; do
    # Skip blank lines and comments
    [[ -z "$line" || "$line" == \#* ]] && continue
    target="$WORK_DIR/$line"
    if [[ -e "$target" ]]; then
        rm -rf "$target"
        info "  removed: $line"
        removed_count=$((removed_count + 1))
    else
        # Silent skip — most .ossignore entries are defensive (LLM helper
        # files, etc.) and not present on every commit. Counted in summary.
        skipped_count=$((skipped_count + 1))
    fi
done < "$OSSIGNORE_FILE"
info "  → removed $removed_count, skipped $skipped_count missing (defensive) entries"

# --- Summary ------------------------------------------------------------------

info "OSS tree contents:"
(cd "$WORK_DIR" && find . -maxdepth 3 -not -path '*/node_modules/*' -not -path './.git/*' -not -path '*/venv/*' -not -path '*/__pycache__/*' | sort)

# --- Push to OSS remote -------------------------------------------------------

if [[ "$DRY_RUN" == true ]]; then
    echo ""
    warn "DRY RUN — no changes pushed."
    warn "Review the tree above. To push for real:"
    warn "  $0 --push"
    exit 0
fi

info "Cloning OSS remote and applying changes to $OSS_REMOTE ($OSS_BRANCH)"

OSS_CLONE="$(mktemp -d)"
# Clone existing history (shallow to save time); if branch doesn't exist yet, init fresh
if git clone --depth=1 --branch "$OSS_BRANCH" "$OSS_REMOTE" "$OSS_CLONE" 2>/dev/null; then
    info "Cloned existing $OSS_BRANCH branch"
else
    warn "Branch $OSS_BRANCH not found on remote — initializing fresh repo"
    git init -b "$OSS_BRANCH" "$OSS_CLONE"
    git -C "$OSS_CLONE" remote add origin "$OSS_REMOTE"
fi

# Replace all tracked content with the new snapshot
# 1. Remove everything except .git
find "$OSS_CLONE" -mindepth 1 -maxdepth 1 -not -name '.git' -exec rm -rf {} +
# 2. Copy the cleaned working tree in
cp -a "$WORK_DIR"/. "$OSS_CLONE"/

cd "$OSS_CLONE"
git add -A

# Only commit if there are actual changes
if git diff --cached --quiet 2>/dev/null; then
    warn "No changes detected — nothing to push."
else
    SOURCE_SHA="$(git -C "$REPO_ROOT" rev-parse --short HEAD)"
    if [[ -n "$OSS_MESSAGE" ]]; then
        COMMIT_MSG="$OSS_MESSAGE

Source: $SOURCE_SHA"
    else
        COMMIT_MSG="chore: sync from upstream $(date +%Y-%m-%d)

Source: $SOURCE_SHA"
    fi
    git commit -m "$COMMIT_MSG"

    git push origin "$OSS_BRANCH"
    info "Done. Pushed to $OSS_REMOTE ($OSS_BRANCH)"
fi

rm -rf "$OSS_CLONE"
