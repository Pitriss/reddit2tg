# standalone Firefox signing

The Firefox XPI is signed during release promotion, not on every branch build. This avoids submitting the same extension version to AMO for every commit.

For a stable release, the promotion workflow uses Mozilla `web-ext sign --channel=unlisted`. It uploads the extension to AMO for automated validation/signing, but does not publish it in the public add-on catalogue. The signed XPI is added to the GitHub Release and its checksum.

Repository Actions secrets required before promoting a stable release:

- `AMO_JWT_ISSUER`: the JWT issuer from the AMO Manage API Keys page.
- `AMO_JWT_SECRET`: the matching JWT secret.

Never put either value in source code, workflow arguments, artifacts, or chat messages. The promotion workflow checks both secrets without printing them. It pins the Firefox extension ID to `session-export@reddit2tg.pitriss`, and the manifest version follows the stable Cargo package version. Re-running promotion for an already published release verifies the existing XPI and does not submit the same version to AMO again.

Prerelease application versions (containing a hyphen) remain unsigned and include the browser ZIPs only. Mozilla signing is reserved for stable numeric versions because extension versions must be monotonically increasing numeric versions for updates.

## GitHub setup

Add the following repository Actions secrets under **Settings -> Secrets and variables -> Actions** before running a stable release promotion:

- `AMO_JWT_ISSUER`
- `AMO_JWT_SECRET`

The build workflow does not need these secrets. Only the manually dispatched stable-release promotion job can access them. Prerelease releases remain unsigned. The first stable promotion submits the add-on for Mozilla's unlisted signing; subsequent stable promotions update the same fixed add-on ID.
