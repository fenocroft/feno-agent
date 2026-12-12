# FenoCroft Pages deployment

The [Pages workflow](../../.github/workflows/pages.yml) builds `site/` with Zola, retrieves the newest two published stable GitHub releases, and publishes the website and repositories as a Pages artifact. GitHub Releases remains the archive; generated `.deb`, `.rpm`, and repository metadata do not go into Git.

On `main`, automatic push runs are limited to `site/`, `packaging/repo/`, and the Pages and release workflow files. A successful tag release also triggers deployment. After importing unrelated Git history, use **Run workflow** if GitHub cannot calculate the changed paths for the force push.

## Provision the signing key

Create or use an offline OpenPGP certification key with a dedicated **RSA signing subkey** for compatibility with APT, DNF4, and DNF5. For a new key, run these commands on the offline key host:

```sh
gpg --quick-generate-key 'FenoCroft Archive <archive@fenocroft.dev>' rsa3072 cert 0
gpg --list-secret-keys --with-subkey-fingerprint
gpg --quick-add-key "$PRIMARY_FINGERPRINT" rsa3072 sign 1y
gpg --list-secret-keys --with-subkey-fingerprint "$PRIMARY_FINGERPRINT"
gpg --armor --export-secret-subkeys "$SIGNING_FINGERPRINT!" > feno-signing-subkey.asc
```

Use the listed fingerprints for the two variables. The export includes the public certificate and the chosen signing subkey, with a stub in place of the primary secret key. Keep the primary secret key, revocation certificate, and backup offline. In the repository's Actions settings:

| Kind | Name | Value |
| --- | --- | --- |
| Variable | `FENO_GPG_KEY_ID` | Full signing subkey fingerprint |
| Secret | `FENO_GPG_PRIVATE_KEY` | Contents of `feno-signing-subkey.asc` |
| Secret | `FENO_GPG_PASSPHRASE` | Subkey passphrase; omit for a passwordless export |

Use repository-level entries if both the Pages and tag workflows should use the key. If you scope them to the `github-pages` environment, Pages signs both repositories and the release workflow publishes its existing Sigstore attestation without a detached GPG signature. Keep prior verification subkeys in the public certificate during a signing-subkey rotation so existing repository clients can transition.

## Configure GitHub Pages and domains

1. In **Settings → Pages**, select **GitHub Actions** as the source and set `fenocroft.dev` as the custom domain. Verify the domain in the organization settings and enable HTTPS in Pages once the certificate is ready.
2. Point the `fenocroft.dev` apex at GitHub Pages (using GitHub's published A/AAAA records or your DNS provider's supported apex alias). The built artifact includes `CNAME` for the canonical origin.
3. Configure HTTPS redirects with the domain provider:

   | Source | Destination |
   | --- | --- |
   | `fenocroft.sh/` | `https://fenocroft.dev/install.sh` |
   | Other `fenocroft.sh` paths | Same path and query at `https://fenocroft.dev` |
   | `fenocroft.com` | Permanent redirect to the same path and query at `https://fenocroft.dev` |
   | `fenocroft.host/` | `https://fenocroft.dev/` until the domain is needed |

4. Run **Website and signed package repositories** from `main`. With no releases, the job deploys the full website and signed but empty repositories. A successful tag release triggers a rebuild using its published packages and, when present, the previous stable release. Check `/apt/dists/stable/InRelease`, `/rpm/repodata/repomd.xml.asc`, and the `.sh` redirect on the deployed domains.

APT clients that cached the original archive label can accept the renamed label once with `sudo apt-get update --allow-releaseinfo-change-label`. The archive origin and signing key are unchanged.

## Verify locally

Install Zola, ShellCheck, Python 3, GnuPG, APT utilities, RPM signing tools, `createrepo_c`, `zstd`, and a Linux container engine. From the repository root:

```sh
CONTAINER_ENGINE=podman bash packaging/repo/test-repo-e2e.sh
```

If your host does not have both package builders, set `FENO_REPO_BUILD_IMAGE=docker.io/library/debian:12` to build the fixtures and signed indexes in a disposable container. The test uses a local HTTP mock and an ephemeral signing key, installs fixtures on Debian 12, Fedora 43, and Rocky Linux 9, and checks that tampered metadata and unsigned packages are rejected. It also exercises the empty-release case and rejects a tampered installer checksum. Deployments verify signatures again using only the published key and enforce the 750 MiB artifact budget before uploading.
