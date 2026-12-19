#!/usr/bin/env python3
"""Daily canary for the newest published Laravel Go release.

`integrations/laravel` requires one exact `go.laravel.com` version, because
Laravel Go is before v1.0 and its API can change in any minor release.
`.github/workflows/laravel-go-canary.yml` runs this script in three steps:

  resolve  reads the pin and the newest release on the Go module proxy (no
           write access);
  bump     moves the requirement and go.sum to one version, without building;
  report   keeps one tracking issue and one bump branch current (needs
           `contents: write` and `issues: write`, and runs no module code).

Actions in this repository cannot open pull requests, so `report` pushes the
bump branch and links its compare page from the tracking issue.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MODULE_DIR = Path('integrations/laravel')
GO_MOD = MODULE_DIR / 'go.mod'
GO_SUM = MODULE_DIR / 'go.sum'
README = MODULE_DIR / 'README.md'
CI_WORKFLOW = Path('.github/workflows/ci.yml')
CANARY_WORKFLOW = Path('.github/workflows/laravel-go-canary.yml')
MODULE = 'go.laravel.com'
ISSUE_TITLE = 'Laravel Go canary: a newer go.laravel.com is published'
ISSUE_LABEL = 'agent:general'
BRANCH_PREFIX = 'automation/laravel-go-'
STATE_MARKER = re.compile(r'<!-- laravel-go-canary: (\S+) (\S+) -->')
# Go module versions are SemVer 2.0.0 with a leading "v". They name a branch
# and are written into files.
VERSION = re.compile(
    r'v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)'
    r'(?:-((?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*)'
    r'(?:\.(?:0|[1-9]\d*|\d*[A-Za-z-][0-9A-Za-z-]*))*))?'
    r'(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?'
)
PIN = re.compile(r'^(\s*go\.laravel\.com )(\S+)(\s*(?://.*)?)$', re.M)
README_PIN = re.compile(r'(Laravel Go `)(v[^`]+)(`)')
GO_IMAGE = re.compile(r'golang:1\.27\.\d+@sha256:[0-9a-f]{64}')
OUTCOMES = {'success', 'failure', 'cancelled', 'skipped'}


class CanaryError(Exception):
    pass


def version(value: str) -> str:
    if not VERSION.fullmatch(value):
        raise CanaryError(f'not a Go module version: {value!r}')
    return value


def precedence(value: str) -> tuple:
    """SemVer precedence, enough for release and pre-release ordering."""
    core, _, pre = value[1:].split('+', 1)[0].partition('-')
    identifiers = tuple((0, int(part), '') if part.isdigit() else (1, 0, part)
                        for part in pre.split('.')) if pre else ()
    return tuple(int(part) for part in core.split('.')), not pre, identifiers


def newer(candidate: str, pinned: str) -> bool:
    return precedence(candidate) > precedence(pinned)


def pinned_version(go_mod: str) -> str:
    matches = PIN.findall(go_mod)
    if len(matches) != 1:
        raise CanaryError(f'{GO_MOD} must require {MODULE} exactly once')
    return version(matches[0][1])


def rewrite_readme(readme: str, target: str) -> str:
    """Move the README's statement of the Laravel Go version."""
    version(target)
    return README_PIN.sub(lambda match: match.group(1) + target + match.group(3), readme)


def go_image(source: str, label: str) -> str:
    images = set(GO_IMAGE.findall(source))
    if len(images) != 1:
        raise CanaryError(f'{label} must name exactly one Go 1.27 image digest')
    return images.pop()


def go_command(arguments: list[str], cwd: Path) -> list[str]:
    """Run Go directly, or in CI's pinned Go image when CANARY_GO_IN_DOCKER=1.

    The report job's runner has no Go 1.27, so it resolves modules in the same
    image as CI. Resolution downloads and verifies modules but runs no code.
    """
    if os.environ.get('CANARY_GO_IN_DOCKER') != '1':
        return ['go', *arguments]
    image = go_image((ROOT / CI_WORKFLOW).read_text(), str(CI_WORKFLOW))
    name = ['--name', f"{os.environ.get('CANARY_GO_CONTAINER_PREFIX', 'sdk-go-laravel-canary')}-go-{os.getpid()}"]
    return ['docker', 'run', '--rm', *name, '--network', 'bridge',
            '--user', f'{os.getuid()}:{os.getgid()}',
            '--env', 'HOME=/tmp', '--env', 'GOTOOLCHAIN=local', '--env', 'GOFLAGS=-mod=mod',
            '--env', 'GOPROXY=https://proxy.golang.org', '--env', 'GOSUMDB=sum.golang.org',
            '--mount', f'type=bind,source={ROOT},target={ROOT}',
            '--workdir', str(cwd), image, 'go', *arguments]


def run_go(*arguments: str, capture: bool = False) -> str:
    cwd = ROOT / MODULE_DIR
    env = {**os.environ, 'GOFLAGS': '-mod=mod', 'GOTOOLCHAIN': 'local'}
    result = subprocess.run(go_command(list(arguments), cwd), cwd=cwd, env=env, check=True, text=True,
                            stdout=subprocess.PIPE if capture else None)
    return result.stdout if capture else ''


def latest_release() -> str:
    """The newest release on the module proxy, as `go get @latest` selects it.

    The go command skips retracted versions and prefers releases over
    pre-releases.
    """
    record = json.loads(run_go('list', '-m', '-json', f'{MODULE}@latest', capture=True))
    return version(record['Version'])


def write_outputs(values: dict[str, str]) -> None:
    lines = ''.join(f'{key}={value}\n' for key, value in values.items())
    sys.stdout.write(lines)
    if output := os.environ.get('GITHUB_OUTPUT'):
        with open(output, 'a', encoding='utf-8') as handle:
            handle.write(lines)


def resolve(_arguments: argparse.Namespace) -> None:
    ci_image = go_image((ROOT / CI_WORKFLOW).read_text(), str(CI_WORKFLOW))
    canary_image = go_image((ROOT / CANARY_WORKFLOW).read_text(), str(CANARY_WORKFLOW))
    if canary_image != ci_image:
        raise CanaryError(f'{CANARY_WORKFLOW} uses {canary_image}; CI tests the integration on {ci_image}')
    pinned = pinned_version((ROOT / GO_MOD).read_text())
    latest = latest_release()
    write_outputs({
        'pinned': pinned,
        'latest': latest,
        'newer': str(newer(latest, pinned)).lower(),
    })


def bump(arguments: argparse.Namespace) -> None:
    target = version(arguments.version)
    pinned_version((ROOT / GO_MOD).read_text())
    # Resolution only: `go get` and `go mod tidy` download and verify modules
    # against the checksum database, and build nothing.
    run_go('get', f'{MODULE}@{target}')
    run_go('mod', 'tidy')
    if pinned_version((ROOT / GO_MOD).read_text()) != target:
        raise CanaryError(f'{GO_MOD} does not require {MODULE} {target} after the update')
    readme_path = ROOT / README
    readme_path.write_text(rewrite_readme(readme_path.read_text(), target))


def gh(*arguments: str, capture: bool = True) -> str:
    result = subprocess.run(['gh', *arguments], check=True, text=True,
                            stdout=subprocess.PIPE if capture else None)
    return result.stdout if capture else ''


def git(*arguments: str) -> str:
    return subprocess.run(['git', *arguments], check=True, text=True, stdout=subprocess.PIPE, cwd=ROOT).stdout


def issue_body(*, pinned: str, latest: str, outcome: str, run_url: str,
               branch: str | None, compare_url: str | None) -> str:
    if outcome == 'success':
        result = (f'The integration passes `go vet` and its tests, including the dev-server tests, and its '
                  f'examples build, with `{MODULE}` {latest}.')
        action = (f'Open a pull request from [`{branch}`]({compare_url}). It moves the requirement, '
                  f'`go.sum` and the README version. Add a `[Laravel Go integration X.Y.Z]` entry to '
                  f'`CHANGELOG.md`, merge once CI passes, then create the annotated '
                  f'`integrations/laravel/vX.Y.Z` tag on the merged commit (CONTRIBUTING.md, companion '
                  f'modules).')
    else:
        result = (f'The integration does not build or pass its tests with `{MODULE}` {latest} '
                  f'(job result: `{outcome}`). The run log and the retained artifact show the failing step.')
        action = (f'Start from [`{branch}`]({compare_url}), which already moves the requirement and '
                  f'`go.sum`. Adapt the integration to the new API, open a pull request, and merge once CI '
                  f'passes.')
    if branch is None:
        action = 'Rerun the canary from the Actions tab. This run did not prepare a bump branch.'
    return (
        f'`integrations/laravel` requires `{MODULE}` {pinned}. The Go module proxy now has {latest}.\n\n'
        f'{result}\n\n'
        f'**Next action:** {action}\n\n'
        f'This issue is complete when the requirement names the newest published `{MODULE}`. The daily '
        f'canary closes it then, and updates this description when a newer release appears.\n\n'
        f'Latest run: {run_url}\n\n'
        f'<!-- laravel-go-canary: {latest} {outcome} -->\n'
    )


def tracking_issue(repository: str) -> dict | None:
    issues = json.loads(gh('issue', 'list', '--repo', repository, '--state', 'open', '--limit', '100',
                           '--search', f'"{ISSUE_TITLE}" in:title', '--json', 'number,title,body'))
    matching = sorted((issue for issue in issues if issue['title'] == ISSUE_TITLE),
                      key=lambda issue: issue['number'])
    return matching[0] if matching else None


def branch_name(latest: str) -> str:
    return BRANCH_PREFIX + version(latest)[1:]


def push_bump_branch(latest: str) -> str:
    """Create the bump branch once. Never rewrite it: people may add fixes there."""
    branch = branch_name(latest)
    exists = subprocess.run(['git', 'ls-remote', '--exit-code', '--heads', 'origin', branch],
                            cwd=ROOT, stdout=subprocess.DEVNULL).returncode == 0
    if exists:
        return branch
    bump(argparse.Namespace(version=latest))
    git('add', '--', str(GO_MOD), str(GO_SUM), str(README))
    git('-c', 'user.name=Richard McDaniel', '-c', 'user.email=1130888+rmcdaniel@users.noreply.github.com',
        'commit', '--quiet', '-m', f'Update go.laravel.com to {latest}',
        '-m', f'Moves the Laravel Go integration\'s go.laravel.com requirement to {latest}, with go.sum '
              'and the README version. Prepared by the scheduled Laravel Go canary.')
    git('push', 'origin', f'HEAD:refs/heads/{branch}')
    return branch


def report(arguments: argparse.Namespace) -> None:
    repository = os.environ['GITHUB_REPOSITORY']
    run_url = f"{os.environ['GITHUB_SERVER_URL']}/{repository}/actions/runs/{os.environ['GITHUB_RUN_ID']}"
    pinned, latest = version(arguments.pinned), version(arguments.latest)
    if arguments.outcome not in OUTCOMES:
        raise CanaryError(f'unknown canary outcome {arguments.outcome!r}')
    issue = tracking_issue(repository)

    if not newer(latest, pinned):
        if issue:
            gh('issue', 'close', str(issue['number']), '--repo', repository, '--comment',
               f'The integration now requires `{MODULE}` {pinned}, the newest published release. {run_url}',
               capture=False)
        print(f'{MODULE} {pinned} is the newest published release')
        return

    branch = compare_url = None
    if arguments.outcome in {'success', 'failure'}:
        try:
            branch = push_bump_branch(latest)
            compare_url = f"{os.environ['GITHUB_SERVER_URL']}/{repository}/compare/main...{branch}?expand=1"
        except (subprocess.CalledProcessError, CanaryError) as error:
            print(f'::warning::could not prepare the bump branch: {error}', file=sys.stderr)
    body = issue_body(pinned=pinned, latest=latest, outcome=arguments.outcome, run_url=run_url,
                      branch=branch, compare_url=compare_url)
    if issue is None:
        gh('issue', 'create', '--repo', repository, '--title', ISSUE_TITLE, '--body', body,
           '--label', ISSUE_LABEL, capture=False)
        return
    previous = STATE_MARKER.search(issue['body'] or '')
    gh('issue', 'edit', str(issue['number']), '--repo', repository, '--body', body, capture=False)
    # Editing a description notifies nobody, so a changed release or result also comments.
    if previous is None or previous.groups() != (latest, arguments.outcome):
        gh('issue', 'comment', str(issue['number']), '--repo', repository, '--body',
           f'`{MODULE}` {latest}: canary `{arguments.outcome}`. {run_url}', capture=False)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('resolve').set_defaults(handler=resolve)
    bump_parser = commands.add_parser('bump')
    bump_parser.add_argument('version')
    bump_parser.set_defaults(handler=bump)
    report_parser = commands.add_parser('report')
    for name in ('pinned', 'latest', 'outcome'):
        report_parser.add_argument(f'--{name}', required=True)
    report_parser.set_defaults(handler=report)
    arguments = parser.parse_args()
    try:
        arguments.handler(arguments)
    except CanaryError as error:
        print(f'laravel-go canary: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
