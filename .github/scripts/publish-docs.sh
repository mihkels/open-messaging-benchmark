#!/usr/bin/env bash
# Builds the documentation of one version into a checkout of the gh-pages branch.
#
#   publish-docs.sh <pages-dir> <version>
#
# <version> is "dev" (built from main) or a release such as 0.7.0. Layout of <pages-dir>:
#
#   versions.json       read by the theme's version selector (mike format)
#   latest/             the newest release, the only indexed copy of the docs
#   X.Y.Z/              every release
#   dev/                main, not released yet
#   index.html, blog/   the landing page and blog, built from main and not versioned; their
#                       copies inside the version directories redirect here
#   everything else redirects to latest/ (dev/ until the first release), so links to the
#   unversioned site that existed before 0.7.0 keep working
#
# Run from the repository root with zensical, llmstxt-standalone and jq on the PATH.
set -euo pipefail

pages=$(cd "$1" && pwd)
version=$2
[[ $version == dev || $version =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "bad version: $version" >&2; exit 1; }
base=$(sed -n 's/^site_url: *//p' mkdocs.yml)
base=${base%/}/

trap 'rm -f mkdocs.version.yml' EXIT

# stub <file> <url>: a page that redirects to <url>
stub() {
  mkdir -p "$(dirname "$1")"
  cat > "$1" <<EOF
<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Redirecting</title>
<link rel="canonical" href="$2">
<meta http-equiv="refresh" content="0; url=$2">
<script>location.replace("$2" + location.search + location.hash)</script>
</head>
<body><a href="$2">$2</a></body>
</html>
EOF
}

# build <directory> <noindex>
build() {
  cat > mkdocs.version.yml <<EOF
INHERIT: mkdocs.yml
site_url: ${base}$1/
extra:
  version:
    provider: mike
    default: latest
  noindex: $2
EOF
  zensical build -f mkdocs.version.yml --clean --strict
  # llmstxt-standalone does not read INHERIT, so it runs on mkdocs.yml and its links are moved here.
  llmstxt-standalone build --quiet
  sed -i.bak "s#${base}#${base}$1/#g" site/llms.txt site/llms-full.txt
  rm site/llms.txt.bak site/llms-full.txt.bak
  rm -rf "${pages:?}/$1"
  cp -R site "$pages/$1"
}

versions="$pages/versions.json"
[[ -f $versions ]] || echo '[]' > "$versions"

if [[ $version == dev ]]; then
  # Until the first release dev/ is the only copy, so it stays indexed.
  build dev "$([[ -d $pages/latest ]] && echo true || echo false)"
  # The landing page and blog at the root come from main and have no version selector.
  zensical build --clean --strict
  for path in index.html 404.html blog assets search.json rss.xsl \
    feed_rss_created.xml feed_rss_updated.xml feed_json_created.json feed_json_updated.json; do
    rm -rf "${pages:?}/$path"
    cp -R "site/$path" "$pages/$path"
  done
else
  build "$version" true
  newest=$( { jq -r '.[].version | select(. != "dev")' "$versions"; echo "$version"; } | sort -V | tail -1)
  [[ $newest == "$version" ]] && build latest false
fi

# Releases newest first with "latest" on the newest, dev on top while it is published.
jq --arg v "$version" --argjson dev "$([[ -d $pages/dev ]] && echo true || echo false)" '
  [.[] | select(.version != "dev" and .version != $v)]
  + (if $v == "dev" then [] else [{version: $v}] end)
  | sort_by(.version | split(".") | map(tonumber)) | reverse
  | to_entries | map(.value + {title: .value.version, aliases: (if .key == 0 then ["latest"] else [] end)})
  | (if $dev then [{version: "dev", title: "dev (unreleased)", aliases: []}] else [] end) + .
' "$versions" > "$versions.tmp"
mv "$versions.tmp" "$versions"

# The landing page and blog are not versioned: their copies in every version lead to the root ones. This runs
# over all versions, not only the one just built, so versions published before this rule get it too.
for version_dir in latest $(jq -r '.[].version' "$versions"); do
  dir="$pages/$version_dir/"
  [[ -d $dir/blog ]] || continue
  stub "${dir}index.html" "$base"
  (cd "$dir" && find blog -name index.html) | while read -r page; do
    stub "$dir$page" "${base}${page%index.html}"
  done
done

# Redirect the unversioned docs paths to latest/. The root navigation and search come from main, so a page
# that only exists in dev/ redirects there. The landing page and blog stay.
for target in dev latest; do
  [[ -d $pages/$target ]] || continue
  (cd "$pages/$target" && find . -name index.html) | while read -r page; do
    dir=${page#./}
    dir=${dir%index.html}
    [[ -z $dir || $dir == blog/* ]] && continue
    stub "$pages/${dir}index.html" "${base}${target}/${dir}"
  done
done
