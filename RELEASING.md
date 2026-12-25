# Releasing

Ensure git-cliff and cargo-release are both installed (run `mise install` to get them)
and run `cargo release [patch|minor]`. If things look good, run again with `--execute`.
Pushing the tag starts the release workflow, which [dist](https://axodotdev.github.io/cargo-dist/)
generates from `dist-workspace.toml`. A release holds the command line for every system, and
the desktop app:

| File | Made by |
| --- | --- |
| `s3glob-gui-x86_64-pc-windows-msvc.msi`, and the same as a `.zip` | dist, as `crates/s3glob-gui/Cargo.toml` says |
| `s3glob-gui-macos.dmg` | `.github/workflows/package-macos.yml` |
| `s3glob-gui-linux-x86_64.AppImage` | `.github/workflows/package-linux.yml` |

A release that isn't a prerelease also goes to the Homebrew tap, `quodlibetor/homebrew-tap`: dist pushes the
formula `s3glob`, and `.github/workflows/homebrew-cask.yml` the [cask](#the-homebrew-cask) `s3glob-gui`.

`package-macos.yml` and `package-linux.yml` also run by hand, from the Actions tab, without a release.

To try the packages without a release, put the label `build-packages` on a pull request from a
branch of this repository, or start
*Try the packages* from the Actions tab once `packages.yml` is on `main`. The Mac, Windows and Linux
packages are then artifacts at the end of the run's page, in zip files. Nothing is published.
To build again, take the label off and put it back. To try the signing, use `package-macos.yml`
itself, as below: *Try the packages* gets no secret, so by hand its Mac job fails while signing is on.

Of the release workflow a pull request only runs dist's `plan`. It never signs, and gets no signing secret.

dist doesn't write or check the two `.wxs` files, because the app's has a Start menu entry that
dist would remove. They alone decide what is in the installers: after a change to a package's name,
description, authors, repository or `[package.metadata.wix]`, edit them by hand.

dist's table of downloads on the release's page has the app for Windows only. The disk image and the
AppImage are in the list of files under it.

## Code signing

One repository variable turns it on and off, under Settings → Secrets and variables →
Actions → Variables:

| `SIGN_RELEASES` | Release |
| --- | --- |
| not set, or `off` | nothing is signed, and no account is needed |
| `windows` | the `.exe` and `.msi` files for Windows are signed, the app's too |
| `macos` | the Mac app is signed and notarized |
| `all` | both |
| anything else | the release stops before it publishes |

The command-line programs for macOS are never signed, and nor is the AppImage: Linux has nobody
who would check. Each program and package has an attestation from GitHub that this repository's
release built it, signed or not. The install scripts, the Homebrew formula, the source archive and
`sha256.sum` have none.

The PowerShell installer, `s3glob-installer.ps1`, is never signed: Windows doesn't warn about
a script that is run the way the README says.

```sh
gh variable set SIGN_RELEASES --body all
gh variable set SIGN_RELEASES --body off
```

While it is on, a file that can't be signed, or has no valid signature, stops the release
before it publishes.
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
   Only the release does, and *Try signing for Windows*.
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

6. Try it without a release, with the test profile. Tag a commit that has the workflow, on any
   branch:

   ```sh
   git tag vtry-windows && git push origin vtry-windows
   ```

   *Try signing for Windows* signs whatever `SIGN_RELEASES` is. Its log shows each file's signature,
   and the files are an artifact of the run. Windows doesn't trust the test profile's.
7. Set `AZURE_SIGNING_PROFILE` to the real profile, and try again with another tag, such as
   `vtry-windows-2`. The run now says that Windows trusts every file.
8. Set `SIGN_RELEASES` to `windows`, or to `all`.

A release with the test profile never publishes: it stops at the check of the signatures.

### Setting up macOS

1. In the Apple developer account make a certificate of the type *Developer ID
   Application*. No other type works, and only the Account Holder can make it, which an
   individual is. If Apple asks for an intermediary, choose *G2 Sub-CA*: certificates of the
   older one stop signing on 1 February 2027. Then get it as a `.p12` file with a password:
   - **on a Mac**, export it from Keychain Access together with its private key;
   - **elsewhere**, make the request with openssl, upload `request.csr`, and join the `.cer`
     file that Apple gives back with the key. The old algorithms are needed: macOS reports a
     wrong password for the ones that openssl uses by itself.

     ```sh
     openssl req -new -newkey rsa:2048 -nodes -keyout key.pem -out request.csr -subj "/CN=s3glob"
     openssl x509 -inform DER -in developerID_application.cer -out certificate.pem
     openssl pkcs12 -export -inkey key.pem -in certificate.pem -out certificate.p12 \
       -keypbe PBE-SHA1-3DES -certpbe PBE-SHA1-3DES -macalg sha1
     ```

   **The certificate lasts one year.** Before it ends, make a new one and replace both
   certificate secrets, or turn signing off for macOS.
2. In App Store Connect, under Users and Access → Integrations, make a *team* key with
   the access *Developer*. Its `.p8` file can be downloaded once. Note the key's id and the
   issuer's id above the list.
3. In GitHub, limit the environment `Apple GUI Build` to tags: under *Deployment branches
   and tags* choose *Selected branches and tags*, and add a rule of the type *Tag* with the
   pattern `v*`. Do this before the next step, or any branch's workflow can read the secrets.
4. Put the secrets in that environment:

   ```sh
   base64 < certificate.p12 | gh secret set APPLE_CERTIFICATE --env "Apple GUI Build"
   gh secret set APPLE_CERTIFICATE_PASSWORD --env "Apple GUI Build"
   gh secret set APPLE_API_KEY --env "Apple GUI Build" < AuthKey_XXXXXXXXXX.p8
   gh secret set APPLE_API_KEY_ID --env "Apple GUI Build"
   gh secret set APPLE_API_ISSUER --env "Apple GUI Build"
   ```

5. Set `SIGN_RELEASES` to `macos`, or to `all`, and try it without a release. Tag a commit that
   has the workflow, on any branch. The tag has to start with `vtry-mac`, which is no version, and
   so starts no release:

   ```sh
   git tag vtry-mac && git push origin vtry-mac
   ```

   The disk image is then an artifact of the run.

Unsigned, the app still runs, but macOS refuses it at first. The user has to try to open it,
then choose *Open Anyway* under System Settings → Privacy & Security, which is there for about
an hour, and enter their password.

### How it works

`.github/release-build-setup.yml` holds two steps that run before the build for Windows. They
log in to Azure and run `.github/scripts/sign-windows.sh`, which turns on dist's own signing
for that one build.

`.github/workflows/package-macos.yml` builds the Mac app for both processors, and
`.github/scripts/package-macos.sh` puts it in a disk image, signed or not.

`.github/workflows/release-signatures.yml` then checks both, for each system that signing is on for.
A file that is missing fails too.

**No pull request reaches a signing secret.** Its run of the release workflow skips every job but
`plan`. If a branch changed that, GitHub would still refuse: Apple's secrets are in an environment
that takes tags only, and Azure accepts tags only. In a release, only the jobs `attest` and dist's
own builds can ask GitHub for the proof of identity that Azure takes.

## The Homebrew cask

`brew install --cask quodlibetor/tap/s3glob-gui` installs the Mac app from the release's disk image, and
links its program as `s3glob-gui`, which `s3glob gui` looks for. The formula `s3glob` in the same tap is the
command line, and neither installs the other.

The release publishes the cask last, and only while `SIGN_RELEASES` is `macos` or `all`: macOS refuses an
unsigned app that Homebrew installed. With signing off, the tap keeps the cask of the last signed release.
The job uses the secret `HOMEBREW_TAP_TOKEN`, as dist's does. If it fails, the release is out all the same:
re-run that job alone. A cask that is in the tap already, or a newer one, is left as it is.

`.github/scripts/homebrew-cask.sh VERSION SHA256` prints the cask. The job *Homebrew cask* of `rust.yml` audits it
on every pull request, without a release. After the first release with it, check the published one on a Mac,
which downloads the image:

```sh
brew install --cask quodlibetor/tap/s3glob-gui
brew audit --cask --online quodlibetor/tap/s3glob-gui
```

`brew uninstall --zap` also removes the search history, which the command line shares.

## winget

winget gets two packages, each from the release's `.msi`: `quodlibetor.s3glob`, the command line, and
`quodlibetor.s3glob-gui`, the desktop app. Neither installs the other. A version is a pull request to
[microsoft/winget-pkgs](https://github.com/microsoft/winget-pkgs), which Microsoft's checks and a moderator accept.

You submit the first version of each. After that `.github/workflows/winget.yml` submits every full release, after
everything else is published, while `SIGN_RELEASES` is `windows` or `all` and `WINGET_RELEASES` is `on`. Any other value of
`WINGET_RELEASES`, or none, turns it off.

### The token

[komac](https://github.com/russellbanks/Komac) makes the pull requests. It needs a *classic* token with the
scope `public_repo`: GitHub lets no fine-grained token, and no app of ours, open a pull request in a
repository of somebody else. Such a token can write to **every** public repository its account can write to.

So make it in an account of its own, which owns a fork of winget-pkgs and can write to nothing else. GitHub allows
one such machine account beside your own. With a token of your own account, whoever gets it can change
this repository and the Homebrew tap.

### Once, after the first signed release

1. In the account that will submit, fork `microsoft/winget-pkgs`, keeping its name, and make the token
   under Settings → Developer settings → Personal access tokens → Tokens (classic).
2. Make the manifests, on Linux on x86_64. The script downloads the release's installers and takes the names,
   codes and checksums from them:

   ```sh
   .github/scripts/winget-manifests.sh X.Y.Z winget-manifests
   ```

3. Read them, then copy the directory to a Windows machine and check each package there. The first command
   needs an administrator's terminal:

   ```powershell
   winget settings --enable LocalManifestFiles
   winget validate --manifest winget-manifests\quodlibetor.s3glob
   winget install --manifest winget-manifests\quodlibetor.s3glob
   winget validate --manifest winget-manifests\quodlibetor.s3glob-gui
   winget install --manifest winget-manifests\quodlibetor.s3glob-gui
   ```

   In a new terminal `s3glob --version` and `s3glob-gui` should work, and `winget list s3glob` should show both.
4. Submit them, one pull request for each. komac shows the manifests, not the account, and asks before it
   submits. If `GITHUB_TOKEN` is set it takes that, whoever's it is, so give it the right one:

   ```sh
   komac=$(.github/scripts/fetch-komac.sh "$(mktemp -d)")
   read -rs GITHUB_TOKEN && export GITHUB_TOKEN   # paste the token of step 1, then Enter
   "$komac" submit winget-manifests/quodlibetor.s3glob
   "$komac" submit winget-manifests/quodlibetor.s3glob-gui
   unset GITHUB_TOKEN
   ```

   Answer what the bots and the moderators ask on the pull requests. Microsoft's contributor agreement has to be
   accepted once, by the account that submits.
5. In this repository make the environment `winget`. Limit it to tags with the pattern `v*`, as in step 3 of
   [Setting up macOS](#setting-up-macos), and then give it the token:

   ```sh
   gh secret set WINGET_TOKEN --env winget
   ```

6. When **both** packages are in winget, turn the job on, and name winget in the README:

   ```sh
   gh variable set WINGET_RELEASES --body on
   ```

### Every release

Look at the two pull requests, which nobody else follows. If the job fails, the release is out all the same:
re-run that job alone. It submits nothing if a pull request for that version exists, open or closed.

- *failed to create branch* means that the fork is too far behind. Press *Sync fork* on its page.
- An invalid token has usually expired. Make a new one, and set `WINGET_TOKEN` again.

The job starts from what winget has for the last version. So change a description or a tag in a pull request to
winget-pkgs: the texts in `winget-manifests.sh` are for the first version only.

To take a newer komac, change the version and the checksum in `.github/scripts/fetch-komac.sh`.

## Third-party licences

Every archive, both `.msi` installers, the Mac app and the AppImage hold a `THIRD-PARTY-LICENSES.txt`:
which code of others is in the program, and its licences. The two, `licences/s3glob` and
`licences/s3glob-gui`, are committed, so a release needs neither the network nor another tool for
them. Each covers every system that the program is released for. Homebrew's formula puts the file in its
`share/s3glob`, and the cask has it in the app. The install scripts, `s3glob self-update` and `cargo install`
leave only the program.

After a change to `Cargo.lock` run `mise run licences` and commit what it changes. It asks
[cargo-about](https://embarkstudios.github.io/cargo-about/) for the licences, and adds `licences/notes`
for what isn't a package of Cargo's. The CI job `Licences` fails while a file is out of date, or if a
dependency's licence isn't one that `licences/about.toml` approves. The files name no versions, so most upgrades
don't change them.

`about.toml` also says what a package embeds under a licence that it doesn't declare, such as icons or C code.
Nothing finds that by itself: look for it when you add a dependency.

## The icon

`crates/s3glob-gui/icon/s3glob.svg` is the drawing. After a change to it run `mise run icon`, which
makes the files for each system, and commit them.
