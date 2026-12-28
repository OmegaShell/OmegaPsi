# OmegaPsi — transaction-local graph
Read-only graph analysis based on actual Pi RPC transaction and receipt. No database, replay or history-wide indexing; no write or wallet operations. Supported routes: configured EVM networks and Tron. Ethereum-style Transfer event logs produce directed links; token amounts are raw unless decimals are explicitly verified. Internal trace calls and unrecognized events are not claimed. The separate published Psi index remains the source of historical address relationships and dated attribution.

GET /psi/api/v1/psi/rpc-graph/{chainId}/{0xTransactionHash}
GET /healthz (private loopback)
Response includes chain_id, transaction_hash, block, receipt_status, observed_logs, edges, indexed=false and explicit truncation. The RPC and receipt hashes and block identity must match. Unknown or unavailable data returns HTTP errors. No false empty result.

Deployment: run graph.py as an unprivileged dedicated process on loopback 18677, with systemd restart-on-failure, bounded memory and request limits. Reverse proxy only this exact GET route alongside the existing read-only Psi API, no DB changes. Python standard library only, no credentials. Keep HTTPS validation, per-chain allowlist and response size limit. Do not expose arbitrary RPC methods or URLs. Test a real confirmed and a failed transaction and reject nonmatching identities before promotion; keep previous service route. Boot policy and current release manifest are maintained in the OmegaLab operational registry.
