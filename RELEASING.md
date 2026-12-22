# Releasing

Ensure git-cliff and cargo-release are both installed (run `mise install` to get them)
and run `cargo release [patch|minor]`. If things look good, run again with `--execute`.
Pushing the tag starts the release workflow, which [dist](https://axodotdev.github.io/cargo-dist/)
generates from `dist-workspace.toml`.

## Code signing

One repository variable turns it on and off, under Settings → Secrets and variables →
Actions → Variables:

| `SIGN_RELEASES` | Release |
| --- | --- |
| not set, or `off` | nothing is signed, and no account is needed |
| `windows` | the `.exe` and `.msi` files for Windows are signed |
| anything else | the release stops before it publishes |

The PowerShell installer, `s3glob-installer.ps1`, is never signed: Windows doesn't warn about
a script that is run the way the README says.

```sh
gh variable set SIGN_RELEASES --body windows
gh variable set SIGN_RELEASES --body off
```

While it is on, a file without a valid signature stops the release before it publishes.
**To get out of that,** turn the variable off and choose "Re-run all jobs" on the release's
run, within 30 days. That needs no commit and no new tag. Don't choose "Re-run failed jobs": the
files that were built already would keep the signatures they have, and nothing would check them.
GitHub doesn't document that a re-run reads a variable's new value, and it hasn't been tried
here. If the new run still signs, delete the tag on GitHub and push it again, which starts a
fresh run:

```sh
git push origin :refs/tags/vX.Y.Z
git push origin vX.Y.Z
```

### Setting up Windows

1. In Azure, follow the
   [Artifact Signing quickstart](https://learn.microsoft.com/en-us/azure/artifact-signing/quickstart)
   up to the certificate profile:
   - register the resource provider `Microsoft.CodeSigning` for the subscription;
   - make a signing account;
   - give yourself the role *Artifact Signing Identity Verifier* and ask for a *public*
     identity validation, which can take weeks. An individual has to live in the USA or
     Canada and to have a billing account of the type Individual;
   - make two certificate profiles, which both need that validation: a *Public Trust Test* one,
     whose signatures Windows doesn't trust, and a *Public Trust* one for releases.
2. Register an app in Microsoft Entra, and give it the role *Artifact Signing Certificate
   Profile Signer* on the signing account.
3. Make GitHub's proof of identity name the kind of ref, so that Azure can accept tags only:

   ```sh
   gh api -X PUT repos/quodlibetor/s3glob/actions/oidc/customization/sub \
     -F use_default=false -f 'include_claim_keys[]=repo' -f 'include_claim_keys[]=ref_type'
   ```

   It changes the subject for every workflow of this repository that logs in this way.
   Only the release does.
4. Give the app a federated credential. Choose the scenario *Other issuer*, not *GitHub
   Actions*, which can't make this subject. A mistake here only shows when a release logs in.
   - Issuer: `https://token.actions.githubusercontent.com`
   - Subject: `repo:quodlibetor/s3glob:ref_type:tag`
   - Audience: `api://AzureADTokenExchange`

   Whoever can push a tag can then sign. Renaming the repository changes the subject.
5. Set these variables. None is a secret, and no password or key is stored in GitHub.

   | Variable | Value |
   | --- | --- |
   | `AZURE_CLIENT_ID` | the app's client id |
   | `AZURE_TENANT_ID` | the directory's id |
   | `AZURE_SUBSCRIPTION_ID` | the subscription's id |
   | `AZURE_SIGNING_ENDPOINT` | the account's region, such as `https://eus.codesigning.azure.net/` |
   | `AZURE_SIGNING_ACCOUNT` | the signing account's name |
   | `AZURE_SIGNING_PROFILE` | the certificate profile's name |

6. Set `SIGN_RELEASES` to `windows` and release a prerelease first:
   `cargo release rc --execute`.

With the test profile that release never publishes: it stops at the check of the signatures,
whose log shows each file's signature and why Windows doesn't trust it. If the reason is
only the test certificate, all the rest works. Its version and tag are taken by then, so
change `AZURE_SIGNING_PROFILE` to the real profile, or turn signing off, and re-run all jobs.

### How it works

`.github/release-build-setup.yml` holds two steps that run before the build for Windows. They
log in to Azure and run `.github/scripts/sign-windows.sh`, which turns on dist's own signing
for that one build. `.github/workflows/release-signatures.yml` then checks the result.
