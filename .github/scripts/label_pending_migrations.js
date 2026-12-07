// Add pending:migration only for PRs whose merge commit is in this push.
// Applied migrations are cleared manually and must not be relabeled by a
// later push that happens to share commits with an older PR.
module.exports = async ({ github, context }) => {
  const commits = new Set();
  for (let page = 1; ; page++) {
    const { data } = await github.rest.repos.compareCommitsWithBasehead({
      ...context.repo,
      basehead: `${context.payload.before}...${context.payload.after}`,
      per_page: 100,
      page,
    });
    for (const commit of data.commits) commits.add(commit.sha);
    if (data.commits.length < 100) break;
  }

  const prs = new Set();
  for (const commit_sha of commits) {
    const associated = await github.paginate(
      github.rest.repos.listPullRequestsAssociatedWithCommit,
      { ...context.repo, commit_sha, per_page: 100 },
    );
    for (const pr of associated) {
      if (
        pr.merged_at &&
        pr.base.ref === 'master' &&
        pr.base.repo.full_name === `${context.repo.owner}/${context.repo.repo}` &&
        commits.has(pr.merge_commit_sha)
      ) prs.add(pr.number);
    }
  }

  const migrations = [];
  for (const pull_number of prs) {
    const files = await github.paginate(github.rest.pulls.listFiles, {
      ...context.repo,
      pull_number,
      per_page: 100,
    });
    if (files.some(file =>
      file.status !== 'removed' &&
      file.filename.startsWith('supabase/migrations/') &&
      file.filename.endsWith('.sql')
    )) migrations.push(pull_number);
  }
  if (!migrations.length) return;

  const name = 'pending:migration';
  try {
    await github.rest.issues.getLabel({ ...context.repo, name });
  } catch (error) {
    if (error.status !== 404) throw error;
    try {
      await github.rest.issues.createLabel({
        ...context.repo,
        name,
        color: '1D76DB',
        description: 'Merged, contains a database migration awaiting application',
      });
    } catch (error) {
      // Separate master pushes may create the label concurrently.
      if (error.status !== 422) throw error;
      await github.rest.issues.getLabel({ ...context.repo, name });
    }
  }
  for (const issue_number of migrations) {
    await github.rest.issues.addLabels({
      ...context.repo,
      issue_number,
      labels: [name],
    });
  }
};
