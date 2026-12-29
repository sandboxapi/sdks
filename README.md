# SandboxAPI SDKs

Official client libraries for [SandboxAPI](https://sandboxapi.dev), an API that runs untrusted code in isolated sandboxes.

| Language | Install | Documentation |
|---|---|---|
| Python 3.10 or later | `pip install sandboxapi-sdk` | [sdks/python](sdks/python/README.md) |
| TypeScript and JavaScript, Node 20 or later | `npm install @sandboxapi/sdk` | [sdks/typescript](sdks/typescript/README.md) |

> The first stable version, 0.1.0, is not yet published. Versions with `dev` in their name are only for testing.

You need a free API key. Sign in at <https://sandboxapi.dev/login/> and create one in the dashboard. The API is documented at <https://sandboxapi.dev/docs/>.

## Help

Email `hello@sandboxapi.dev` with the SDK version and the request ID from the error. Never post an API key, or code or data that is not public. Report a security problem as described in [SECURITY.md](SECURITY.md).

## About this repository

This repository holds the source of the SDKs and publishes the packages to PyPI and npm. The files are copied here from the repository where the SDKs are developed, so a pull request cannot be merged here directly. Please email your suggestion instead.

`sdks/contracts/` has example API responses that the tests of every SDK read.

MIT licensed. See [LICENSE](LICENSE).
