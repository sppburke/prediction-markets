# Git and GitHub commands for a dev cycle

Replace `<name>`, `<issue>` and `<pr>`. Write any longer text to a file; never put it inside a shell
command. If git answers `Permission denied (publickey)`, run `export SSH_AUTH_SOCK=/run/user/1000/gcr/ssh`.

## Start

```bash
gh pr list --state open --json number,title,headRefName
gh issue view <issue> --comments                         # if there is one
git branch --all --list '*feat/*'
git worktree list                                        # for each one: git -C <folder> status --short
git fetch origin main && git worktree add /mnt/data/pm-<name> -b feat/<name> origin/main &&
  cd /mnt/data/pm-<name> && export CARGO_TARGET_DIR=/mnt/data/cargo-target/pm-<name>
```

## Test and push

`local` needs Docker, `psql`, Node, the cargo tools and a Python environment prepared like the analytics
step in `.github/workflows/ci.yml`. The main checkout's `.venv-analysis` is one.

It takes up to an hour: start it detached, as `AGENTS.md` says. It refuses uncommitted changes. `--jobs <n>` runs
fewer suites at once.

```bash
/path/to/main/checkout/.venv-analysis/bin/python3 scripts/run_ci_suites.py local
```

Exit status 0 allows the push of the commit that its last line names. The push below stops if you have committed
since, or if `main` has moved; then merge `main` if needed and run `local` again.

```bash
git fetch origin main && [ "$(git rev-parse HEAD)" = <tested commit> ] &&
  git merge-base --is-ancestor origin/main HEAD && git push -u origin feat/<name>
```

## Pull request

```bash
gh pr create --base main --head feat/<name> --title "<area>: <what changes>" --body-file <file>
gh api -X PATCH repos/{owner}/{repo}/pulls/<pr> -F body=@<file>     # change the body later
```

The title becomes the commit subject on `main`. The body says, in this order and in plain words:

- **Summary**: what is different and why, with `Refs #<issue>` if there is one. Not `Closes`: the issue closes
  after the deployment.
- **Checks**: commands and results, including the run from end to end.
- **Review**: rounds, and each declined finding with its reason.
- **Impact**: money and risk, replay, stored data and settings, deployment steps, how to undo it.
- **Shortcuts**: "none", or each one.

## Merge

```bash
gh pr checks <pr> --watch --fail-fast && git fetch origin main \
  && git merge-base --is-ancestor origin/main HEAD \
  && gh pr merge <pr> --squash --match-head-commit "$(git rev-parse HEAD)"
gh pr view <pr> --json state,mergeCommit                 # after any error, trust this, not the error
```

It stops if a check fails or `main` moved; in the second case merge `main`, run `local` and push again. After the
merge, wait for every run of the merge commit on `main` (a website change starts two):

```bash
gh run list --branch main --commit <merge commit> --json databaseId,name,status,conclusion
gh run watch <run> --exit-status
```

## Clean up, after `main` is green and the change is live

```bash
cd /path/to/main/checkout && git worktree remove /mnt/data/pm-<name> &&
  git branch -D feat/<name> && git push origin --delete feat/<name> &&
  rm -rf /mnt/data/cargo-target/pm-<name>
```
