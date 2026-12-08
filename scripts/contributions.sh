#!/usr/bin/env bash
# Preuves de contribution pour la fiche individuelle : ./scripts/contributions.sh
set -euo pipefail
echo "== Commits par auteur (hors merges) =="
git shortlog -sne --no-merges HEAD
echo; echo "== Lignes ajoutées / supprimées par auteur =="
git log --no-merges --format='AUTHOR:%an' --numstat | awk '
  /^AUTHOR:/ {a=substr($0,8); next}
  NF==3 && $1!="-" {add[a]+=$1; del[a]+=$2}
  END {for (k in add) printf "%-25s +%d / -%d\n", k, add[k], del[k]}'
echo; echo "== Fichiers touchés par auteur =="
for a in $(git log --format='%an' | sort -u | tr ' ' '_'); do
  n=$(git log --no-merges --author="${a//_/ }" --name-only --format= | sort -u | grep -c . || true)
  printf "%-25s %s fichiers\n" "${a//_/ }" "$n"
done
echo; echo "== Pull Requests relues (nécessite gh) =="
command -v gh >/dev/null && gh pr list --state merged --json number,title,author,reviews \
  --jq '.[] | "#\(.number) \(.title) — auteur \(.author.login), relue par \([.reviews[].author.login]|unique|join(","))"' || echo "(gh non installé : voir l'onglet Insights de GitHub)"
