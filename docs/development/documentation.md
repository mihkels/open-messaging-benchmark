<!--
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Documentation

This site is built with [Zensical](https://zensical.org/), the successor to Material for MkDocs, from
the `docs/` directory and
[`mkdocs.yml`](https://github.com/mihkels/open-messaging-benchmark/blob/main/mkdocs.yml) at the repository
root. Zensical reads `mkdocs.yml` directly. This page explains how to preview the site, the conventions
pages follow, how to add a driver page and how to write a blog post.

## Local preview

The Python dependencies are listed in
[`docs/requirements.in`](https://github.com/mihkels/open-messaging-benchmark/blob/main/docs/requirements.in)
and locked, with every transitive package pinned and hashed, in
[`docs/requirements.txt`](https://github.com/mihkels/open-messaging-benchmark/blob/main/docs/requirements.txt).
Install with `--require-hashes --only-binary :all:` so pip rejects unhashed packages and never runs a
source distribution's build script. Dependabot keeps both files up to date.
`mise install` provides Python (see [Building the project](building-the-project.md#tools)). CI builds
the site with Python 3.13 (`docs.yml`); Zensical needs Python 3.11 or newer locally. Zensical is in
beta, so `docs/requirements.in` pins an exact version. To preview or validate docs, use a virtual environment outside the checkout and install
dependencies only when missing.

From the repository root, set `DOCS_VENV` to that environment's absolute path:

```bash
DOCS_VENV="/absolute/path/outside-checkout/docs-venv"
```

If the documentation dependencies are missing:

```bash
python3 -m venv "$DOCS_VENV"
"$DOCS_VENV/bin/pip" install --require-hashes --only-binary :all: -r docs/requirements.txt
```

To preview:

```bash
"$DOCS_VENV/bin/zensical" serve
```

`zensical serve` serves the site at `http://localhost:8000/` and reloads it when files change.

Before opening a pull request, build the site the way CI does:

```bash
"$DOCS_VENV/bin/zensical" build --clean --strict
```

`mkdocs.yml` also sets `strict: true`, so any warning fails the build, such as a link to a missing page
or a missing anchor. Zensical does not warn about a page in `docs/` that is not in the navigation, so
check the `nav` by hand when you add a page. The output goes to `site/`.

CI then generates [`llms.txt`](https://llmstxt.org/) for agents and LLM tools with
[`llmstxt-standalone`](https://pypi.org/project/llmstxt-standalone/), because Zensical cannot run
MkDocs plugins yet. It reads the built `site/` and writes `llms.txt` (a page index grouped by the
`nav`), `llms-full.txt` (every page as one Markdown file) and an `index.md` next to each page's
`index.html`. To check the output locally, run it after the build:

```bash
"$DOCS_VENV/bin/llmstxt-standalone" build
```

`zensical serve` does not serve these files.

To add or bump a docs dependency, edit `docs/requirements.in`, then regenerate the lock file with
Python 3.13 (the version CI uses) and commit both files:

```bash
cd docs && uvx --python 3.13 --from pip-tools pip-compile --generate-hashes --allow-unsafe --strip-extras requirements.in
```

## Navigation

The navigation is defined explicitly in the `nav` section of `mkdocs.yml`. A new page appears only after
it is added there:

```yaml
nav:
  - Docs:
    - Driver development:
        - Architecture: development/architecture.md
        - Building the project: development/building-the-project.md
```

The top-level entries are the tabs: **Home**, **Docs** and **Blog**. Documentation sections go under
`Docs`. Blog posts are not listed in the `nav`; the blog plugin adds them.

Pages are grouped by audience:

|     Directory      |                            Contents                             |
|--------------------|-----------------------------------------------------------------|
| `getting-started/` | First runs, from a single host to distributed workers           |
| `guides/`          | Tasks: workloads, payloads, results, monitoring, containers     |
| `drivers/`         | One page per driver, plus an overview                           |
| `methodology/`     | How to design and compare benchmarks                            |
| `reference/`       | CLI, workload schema, runtime settings, results schema          |
| `development/`     | Framework architecture, building, driver development, this page |
| `blog/`            | Blog index, `.authors.yml` and the posts in `blog/posts/`       |

## Page conventions

The Maven build checks Markdown files like source files, so pages must satisfy the same checks.

**License header.** For Markdown files covered by the root `pom.xml` license check, place the Apache
license header as an HTML comment at the top of the file:

```text
<!--
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->
```

`mvn license:format` adds it to new files.

**Formatting.** Spotless formats every Markdown file in the repository with flexmark (`mvn spotless:apply` in the repository root),
and `mvn verify` there fails on unformatted files. Keep pages to plain CommonMark with tables and fenced code
blocks:

- Start with the license header for files covered by the root `pom.xml` license check, then one
  `# Title`; blog posts start with YAML front matter instead. Use `##` and `###` below the title.
- Give every fenced code block a language, such as `bash`, `yaml`, `json`, `java` or `text`.
- Do not use MkDocs admonitions (`!!! note`), content tabs, or other syntax that depends on indentation,
  because the formatter can break it. Write notes as a blockquote: `> **Note:** ...`.
- Do not use Mermaid. Draw diagrams as text in a `text` code block.

**Links.**

- Link to other pages of this site with relative links to the `.md` file, for example
  `[Workloads](../guides/workloads.md)` or `[CLI](../reference/cli.md#binbenchmark)`. Strict mode checks
  that the target exists.
- Link to repository files with absolute GitHub URLs:
  `https://github.com/mihkels/open-messaging-benchmark/blob/main/<path>` for files and
  `https://github.com/mihkels/open-messaging-benchmark/tree/main/<path>` for directories. Relative links
  that leave `docs/` are not part of the site and do not work there.

**Content.**

- Check every statement against the source. Do not describe features that the code does not implement.
- Do not publish performance numbers or comparisons between systems.
- State whether paths are relative to the repository root (source checkout) or to the distribution
  directory (`/benchmark` in the container images). Driver YAML files are at
  `drivers/java/*/configuration/*.yaml` in both; the `drivers/driver-*` directories of the distribution are plugin bundles.
- Each driver page includes **Local Docker Compose** and **Local kind cluster** quickstarts using
  registered contract cases, with prerequisites, results, cleanup and platform restrictions.
  Link both from the driver's README and the [driver index](../drivers/index.md#local-quickstarts).
  Reuse the existing matrix and shared setup rather than maintaining separate example stacks.
- The landing page (`overrides/home.html`) shows output and charts from one recorded Quickstart run,
  generated by `docs/demo/render_demo.py` and labelled as example output. This is the only place
  numbers appear, and they must not be presented as a measurement of any system.

## Landing page

The home page does not use the normal page template.
[`overrides/main.html`](https://github.com/mihkels/open-messaging-benchmark/blob/main/overrides/main.html)
selects
[`overrides/home.html`](https://github.com/mihkels/open-messaging-benchmark/blob/main/overrides/home.html)
for the home page, because YAML front matter (`template: home.html`) cannot precede the license header.

- The driver grid is
  [`overrides/partials/omb-drivers.html`](https://github.com/mihkels/open-messaging-benchmark/blob/main/overrides/partials/omb-drivers.html).
  Its logos are from [Simple Icons](https://simpleicons.org/) (CC0).
- To refresh the demo, rerun the [Quickstart](../getting-started/quickstart.md), save the coordinator
  output to `docs/demo/quickstart-run.log` and the result file to `docs/demo/quickstart-result.json`,
  then run `python3 docs/demo/render_demo.py` from the repository root. It rewrites
  `overrides/partials/omb-demo-terminal.html` and `overrides/partials/omb-demo-charts.html`.
- Theme colors are defined in
  [`docs/assets/stylesheets/extra.css`](https://github.com/mihkels/open-messaging-benchmark/blob/main/docs/assets/stylesheets/extra.css).

## Analytics

The site uses Google Analytics 4 through the Zensical theme. The `extra.analytics` and `extra.consent`
sections of `mkdocs.yml` hold the measurement ID, the "Was this page helpful?" widget and the cookie
banner. Google Analytics loads only after a visitor accepts analytics cookies; the "Change cookie
settings" link in the footer reopens the banner. Pages served by `zensical serve` load it too once you
accept, so reject the banner while previewing.

The theme sends page views, `search` (the search term) and `feedback` (`page` and `data`, 1 for helpful
and 0 for not helpful). Custom events are sent from
[`docs/assets/javascripts/site.js`](https://github.com/mihkels/open-messaging-benchmark/blob/main/docs/assets/javascripts/site.js):

|      Event      |                Sent when                |            Parameters            |
|-----------------|-----------------------------------------|----------------------------------|
| `code_copy`     | A code block copy button is clicked     | `snippet`: first copied line     |
| `cta_click`     | A landing page hero button is clicked   | `target`: `quickstart`, `github` |
| `driver_select` | A landing page driver card is clicked   | `driver`: driver page name       |
| `demo_replay`   | The landing page demo Replay is clicked | none                             |

To track another element, add `data-omb-event="<event name>"` and optionally `data-omb-target` or
`data-omb-driver` to it. Parameters show in Google Analytics reports only after they are registered as
event-scoped custom dimensions (**Admin > Custom definitions**).

## Adding a driver page

Each driver has a page in `docs/drivers/`. Every driver page uses the same sections, in this order:

|                   Section                   |                                           Contents                                            |
|---------------------------------------------|-----------------------------------------------------------------------------------------------|
| Summary table                               | Key facts at a glance: module, plugin id, driver class, configuration files                   |
| Prerequisites and broker setup              | What must be running and configured on the broker side                                        |
| Minimal configuration and benchmark command | The smallest working driver YAML and the `bin/benchmark` command that uses it                 |
| Configuration reference                     | Every key the driver reads, with its default and meaning                                      |
| Semantics                                   | How topics, subscriptions, keys, acknowledgements and the publish timestamp map to the broker |
| Tuning examples                             | Settings that change the measurement, and what the shipped YAML variants change               |
| Troubleshooting and verification            | Common errors, and how to confirm the run behaved as configured                               |

Adding a driver page takes four changes:

1. Add the page, `docs/drivers/<name>.md`, with the sections above.
2. Add a `nav` entry under `Docs > Drivers` in `mkdocs.yml`.
3. Update the module README, `drivers/java/<name>/README.md`, to link to the page on the published site, for
   example `https://mihkels.github.io/open-messaging-benchmark/drivers/<name>/`.
4. Add a row for the driver to the overview table in `docs/drivers/index.md`.

For the driver itself, see [Implementing a driver](implementing-a-driver.md).

## Writing a blog post

Posts live in `docs/blog/posts/`, one Markdown file per post. A post starts with YAML front matter that
sets its date, authors and categories, then a `# Title`. The excerpt shown on the blog index ends at the
`<!-- more -->` marker:

```markdown
---
date: 2026-11-12
authors:
  - mihkels
categories:
  - Project news
---

# Post title

The first paragraph is the excerpt.

<!-- more -->

The rest of the post.
```

- The post is published at `/blog/<year>/<month>/<day>/<slug>/`, where the slug comes from the title.
  Changing the title or date later changes the URL.
- Authors are defined in `docs/blog/.authors.yml`. Add yourself there before your first post.
- Add `draft: true` to the front matter to keep a post out of the published site. `zensical serve`
  still shows drafts.
- Front matter must be the first thing in the file, so posts are excluded from the license header and
  Spotless checks. Keep them to the same plain CommonMark as other pages anyway.
- Posts are also published as RSS (`feed_rss_created.xml`) and JSON (`feed_json_created.json`) feeds.

## Publishing

The site is published to <https://mihkels.github.io/open-messaging-benchmark/> by the GitHub Actions
workflow `.github/workflows/docs.yml`. Every release keeps its own copy of the documentation pages, and a
version selector in the header of those pages switches between them. The landing page and the blog are not
versioned:

|      Path       |                                      Content                                      |
|-----------------|-----------------------------------------------------------------------------------|
| `latest/`       | The newest release. The only copy search engines index                            |
| `X.Y.Z/`        | Every release from 0.7.0 on                                                       |
| `dev/`          | `main`, not released yet                                                          |
| `versions.json` | The list the version selector reads                                               |
| `/`, `blog/`    | The landing page and the blog, built from `main` without a version selector       |
| Any other path  | Redirects to the same page under `latest/`, so links from before 0.7.0 still work |

- A release tag `vX.Y.Z` builds that release into `X.Y.Z/`, and into `latest/` when it is the newest release.
  Release docs do not change after the tag.
- Pushes to `main` that change `docs/`, `overrides/`, `mkdocs.yml` or the workflow rebuild `dev/`, the landing
  page and the blog. Documentation pages outside `latest/` show a banner that points to the same page in the
  latest release and carry `noindex`. The copies of the landing page and blog inside each version redirect to
  the root ones.
- `extra.scope` in `mkdocs.yml` keeps cookie consent and the colour scheme for the whole site, so they carry
  over between versions.
- Each version also has its own `llms.txt`, for example
  <https://mihkels.github.io/open-messaging-benchmark/latest/llms.txt>.
- The workflow can be started manually from the Actions tab: on `main` it rebuilds `dev/`, on a release tag it
  rebuilds that release.
- Pull requests to `main` that change those paths only build the site, so broken links and
  navigation errors are reported before a merge, but nothing is deployed.

All versions are kept in the `gh-pages` branch, which `.github/scripts/publish-docs.sh` updates and the workflow
force-pushes as a single commit. GitHub Pages deploys that branch from `main` runs only, so a release run asks
`main` to deploy after it pushes. Do not edit `gh-pages` by hand.

`site_url`, `repo_url` and `edit_uri` in `mkdocs.yml` point at this repository, so the "Edit this page" action
opens the page on the `main` branch.

Deployment requires GitHub Pages to be enabled once for the repository with **Settings > Pages >
Build and deployment > Source** set to **GitHub Actions**.
