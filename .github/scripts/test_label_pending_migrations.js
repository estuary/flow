// Run with: node --test .github/scripts/test_label_pending_migrations.js
const assert = require('node:assert/strict');
const test = require('node:test');
const labelMigrations = require('./label_pending_migrations');

const migration = { status: 'added', filename: 'supabase/migrations/001_example.sql' };
const pr = (number, merge_commit_sha, overrides = {}) => ({
  number,
  merge_commit_sha,
  merged_at: '2026-12-07T12:00:00Z',
  base: { ref: 'master', repo: { full_name: 'estuary/flow' } },
  ...overrides,
});

function fixture({ commits = [], associated = {}, files = {}, issues = {} } = {}) {
  const calls = { pages: [], files: [], labels: [] };
  const github = {
    rest: {
      repos: {
        compareCommitsWithBasehead: async ({ basehead, page, per_page }) => {
          assert.equal(basehead, 'before...after');
          calls.pages.push(page);
          return { data: { commits: commits.slice((page - 1) * per_page, page * per_page)
            .map(sha => ({ sha })) } };
        },
        listPullRequestsAssociatedWithCommit: async ({ commit_sha }) => associated[commit_sha] || [],
      },
      pulls: {
        listFiles: async ({ pull_number }) => {
          calls.files.push(pull_number);
          return files[pull_number] || [];
        },
      },
      issues: {
        getLabel: async () => {},
        createLabel: async () => { assert.fail('unexpected label creation'); },
        addLabels: async ({ issue_number, labels }) => {
          assert.deepEqual(labels, ['pending:migration']);
          calls.labels.push(issue_number);
        },
        ...issues,
      },
    },
    paginate: (method, args) => method(args),
  };
  return {
    calls,
    run: () => labelMigrations({ github, context: {
      repo: { owner: 'estuary', repo: 'flow' },
      payload: { before: 'before', after: 'after' },
    } }),
  };
}

test('labels each migration PR once across squash, merge, and rebase commits in one push', async () => {
  const f = fixture({
    commits: ['squash', 'branch', 'merge', 'rebase1', 'rebase2'],
    associated: {
      squash: [pr(1, 'squash')],
      branch: [pr(2, 'merge')],
      merge: [pr(2, 'merge')],
      rebase1: [pr(3, 'rebase2')],
      rebase2: [pr(3, 'rebase2')],
    },
    files: { 1: [migration], 2: [migration], 3: [migration] },
  });
  await f.run();
  assert.deepEqual(f.calls.labels, [1, 2, 3]);
  assert.deepEqual(f.calls.files, [1, 2, 3]);
});

test('does not relabel historical PRs or label open PRs and PRs targeting other branches/repos', async () => {
  const f = fixture({
    commits: ['new'],
    associated: { new: [
      pr(1, 'old'),
      pr(2, 'new', { merged_at: null }),
      pr(3, 'new', { base: { ref: 'release', repo: { full_name: 'estuary/flow' } } }),
      pr(4, 'new', { base: { ref: 'master', repo: { full_name: 'acme/flow' } } }),
    ] },
  });
  await f.run();
  assert.deepEqual(f.calls.files, []);
  assert.deepEqual(f.calls.labels, []);
});

test('finds merges beyond the first page of pushed commits', async () => {
  const f = fixture({
    commits: Array.from({ length: 101 }, (_, i) => `commit${i}`),
    associated: { commit100: [pr(1, 'commit100')] },
    files: { 1: [migration] },
  });
  await f.run();
  assert.deepEqual(f.calls.pages, [1, 2]);
  assert.deepEqual(f.calls.labels, [1]);
});

test('only labels non-removed SQL migrations', async () => {
  const commits = ['a', 'b', 'c', 'd'];
  const f = fixture({
    commits,
    associated: Object.fromEntries(commits.map((sha, i) => [sha, [pr(i + 1, sha)]])),
    files: {
      1: [{ ...migration, status: 'removed' }],
      2: [{ ...migration, filename: 'supabase/tests/example.sql' }],
      3: [{ ...migration, filename: 'supabase/migrations/README.md' }],
      4: [{ ...migration, status: 'modified' }],
    },
  });
  await f.run();
  assert.deepEqual(f.calls.labels, [4]);
});

test('direct pushes without associated PRs need no label writes', async () => {
  const f = fixture({ commits: ['direct'] });
  await f.run();
  assert.deepEqual(f.calls.labels, []);
});

test('tolerates another push concurrently creating the label', async () => {
  let reads = 0;
  const f = fixture({
    commits: ['merge'], associated: { merge: [pr(1, 'merge')] }, files: { 1: [migration] },
    issues: {
      getLabel: async () => { if (reads++ === 0) throw { status: 404 }; },
      createLabel: async () => { throw { status: 422 }; },
    },
  });
  await f.run();
  assert.equal(reads, 2);
  assert.deepEqual(f.calls.labels, [1]);
});

test('surfaces permission errors instead of silently skipping migrations', async () => {
  const denied = new Error('Forbidden');
  denied.status = 403;
  const f = fixture({
    commits: ['merge'], associated: { merge: [pr(1, 'merge')] }, files: { 1: [migration] },
    issues: { getLabel: async () => { throw denied; } },
  });
  await assert.rejects(f.run(), denied);
  assert.deepEqual(f.calls.labels, []);
});
