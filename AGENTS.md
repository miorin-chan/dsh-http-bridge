# Agent Guidelines

Package-specific rules for `@miorin/dsh-http-bridge`, supplementing the enclosing workspace `AGENTS.md`,
`AGENTS.local.md`, and `packages/AGENTS.md`.

## Scope

- `@miorin/dsh-http-bridge` is a zero-runtime-dependency isomorphic library
  for DSH plugins using exact `connection.fetch` routes, SSE streams, and Client `__DSH_TRANSPORT__.fetch` calls.
  Keep it within the scope and invariants recorded in [DESIGN.md](DESIGN.md).
- Do not overlap with DSH's own `ctx.connection.rpc` logical channels or `dsh-api-gateway` WebSocket mux.

## Project documentation

- `README.md` is for consumers and prefers English; `README.zh.md` is its Chinese version.
- [DESIGN.md](DESIGN.md) is the product design entry point in Chinese.
- `CHANGELOG.md` records changes for each release.

## Implementation

- Keep `dependencies` and `peerDependencies` absent, and keep `types: []` in `tsconfig.build.json`
  so `src/` uses only standard ES2023 and WHATWG web APIs.
- Published artifacts under `dist/` must not import or leak `@deepseek-ai/*` or `node:*`.
- Run `npm run check` (`build`, `typecheck`, `test:unit`, and `build.mts --check`) and `npm pack --dry-run`.
