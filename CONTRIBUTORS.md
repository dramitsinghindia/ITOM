# Contributors

The following people have contributed to the ITOM system:

| Contributor | GitHub | Role |
|-------------|--------|------|
| Amit Singh | [@dramitsinghindia](https://github.com/dramitsinghindia) | Creator, Maintainer |

## How to be credited for contributions

To have your commits count toward your GitHub contributions graph:

1. Make sure your local git email matches an email added to your GitHub account:
   ```bash
   git config user.email "your-email@example.com"
   ```

2. Add and verify that email at https://github.com/settings/emails

3. For existing commits already pushed with a different email, you can rewrite history:
   ```bash
   git filter-branch -f --env-filter '
   OLD_EMAIL="your-old-email@example.com"
   CORRECT_NAME="dramitsinghindia"
   CORRECT_EMAIL="your-verified-email@example.com"
   if [ "$GIT_COMMITTER_EMAIL" = "$OLD_EMAIL" ]
   then
       export GIT_COMMITTER_NAME="$CORRECT_NAME"
       export GIT_COMMITTER_EMAIL="$CORRECT_EMAIL"
       export GIT_AUTHOR_NAME="$CORRECT_NAME"
       export GIT_AUTHOR_EMAIL="$CORRECT_EMAIL"
   fi
   ' --tag-name-filter cat -- --branches --tags
   ```

## Adding a collaborator to this repository

To give @dramitsinghindia write access to this repo:

1. Go to https://github.com/dramitsinghindia/ITOM/settings/access
2. Click **"Invite a collaborator"**
3. Enter `dramitsinghindia`
4. Select role (Read / Triage / Write / Maintain / Admin)
5. Send invitation — @dramitsinghindia must accept it

Alternatively, via the GitHub API (requires a personal access token):

```bash
curl -X PUT \
  -H "Authorization: token YOUR_GITHUB_TOKEN" \
  -H "Accept: application/vnd.github+json" \
  https://api.github.com/repos/dramitsinghindia/ITOM/collaborators/dramitsinghindia \
  -d '{"permission":"maintain"}'
```

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/your-feature`)
3. Commit your changes (`git commit -m 'feat: describe your change'`)
4. Push to the branch (`git push origin feature/your-feature`)
5. Open a Pull Request
